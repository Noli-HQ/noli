# Releasing

[`.github/workflows/release.yml`](../../.github/workflows/release.yml) builds, checks, signs and publishes a release for every system Noli ships. Only the owner cuts a release. No workflow creates a tag, and only a stable `vX.Y.Z` tag push publishes one.

| System               | Desktop                       | Headless                     | Built on                                     | Checked by                                                                                                    |
| -------------------- | ----------------------------- | ---------------------------- | -------------------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| macOS, Apple silicon | dmg                           | `.tar.gz`                    | `macos-latest`, or the owner's Mac           | Update qualification, archive smoke run                                                                       |
| macOS, Intel         | dmg                           | `.tar.gz`                    | `macos-26-intel`                             | The same                                                                                                      |
| Linux, x86-64        | AppImage, Flatpak, `.deb`     | `.tar.gz`, `noli-server.deb` | `ubuntu-24.04`                               | The same, and each package installed; the `.deb` app opened                                                   |
| Linux, ARM           | AppImage, Flatpak, `.deb`     | `.tar.gz`, `noli-server.deb` | `ubuntu-24.04-arm`                           | The same                                                                                                      |
| Windows, x86-64      | Installer (`x64-setup.exe`)   | `.zip`                       | `ubuntu-24.04`, cross-built as upstream does | Update qualification with forced failures for both, installed and opened on `windows-2025`, archive smoke run |
| Windows, ARM         | Installer (`arm64-setup.exe`) | `.zip`                       | `ubuntu-24.04`, cross-built                  | The same on `windows-11-arm`                                                                                  |

Never drop a system because nobody here can test it (port plan, section 9). If one breaks, fix it in a follow-up release and say so in the notes. A job that fails for any system stops the release, so what is published is always the whole set.

The Intel macOS desktop updater target is `darwin-x86_64-macos13-app` (not the pre-0.2.2 `darwin-x86_64-app`), so existing macOS 12.7.6 Monterey installs receive a safe link-only offer instead of replacing themselves with a Ventura-only bundle, while Intel macOS 13+ installs on `0.2.2` and later self-update normally and verify `LSMinimumSystemVersion` before swapping.

A Windows install updates itself through its installer. The updater key signs both installers, and `windows-check` updates an older build to the exact file on each CPU. It first makes the same install fail, by stopping it midway and by damaging a file, and requires the previous version back and able to update again. [`scripts/lib/windows-after-sign.ts`](../../scripts/lib/windows-after-sign.ts) writes the list of files that update checks; anything that changes a packaged file after that hook breaks every Windows update.

The headless `.zip` files are signed and qualified too. `windows-headless-check` installs an older archive with `noli.exe install` and updates and rolls back in the real scheduled tasks. It also kills the updater and a rollback between their steps, lets the task's own trigger win against it, and gives it a new version that does not start, whose printed recovery steps it then runs ([`scripts/qualify-headless-update.ts`](../../scripts/qualify-headless-update.ts)). It uses the runner's own profile and user environment, so it has a machine to itself.

The Windows files are not code-signed, since Noli has no Windows certificate: SmartScreen warns on first run, and the release notes should say so. With `AZURE_TRUSTED_SIGNING_*` set and `--signed` passed, the packager already signs them.

## One-time setup

Repository secrets (**Settings → Secrets and variables → Actions**). Noli's release already used the first three, so they carry over:

| Secret                              | Holds                                                                                                                                                                                                                                                                                                                                                           |
| ----------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `APPLE_CERTIFICATE`                 | The Developer ID Application certificate and key, as base64 of a `.p12`                                                                                                                                                                                                                                                                                         |
| `APPLE_CERTIFICATE_PASSWORD`        | The `.p12` password                                                                                                                                                                                                                                                                                                                                             |
| `APPLE_SIGNING_IDENTITY`            | `Developer ID Application: <Name> (<TEAMID>)`; the team ID comes from it                                                                                                                                                                                                                                                                                        |
| `MACOS_PROVISIONING_PROFILE`        | Optional and new: base64 of the Developer ID provisioning profile for the app ID `codes.noli`. It adds the in-app browser's passkeys: Touch ID passkeys when it grants the app's `webauthn` keychain group, and passkeys for web sites when it grants `com.apple.developer.web-browser.public-key-credential`, a restricted entitlement Apple grants on request |
| `MACOS_CANARY_PROVISIONING_PROFILE` | Optional: base64 of the Developer ID provisioning profile for the Canary app ID `codes.noli.canary`. When omitted, Canary signs without passkey entitlements and never reuses Stable's `MACOS_PROVISIONING_PROFILE`                                                                                                                                             |

Without the first three, the macOS build is unsigned; a tag release then fails. Without the profile, the app is signed with the base entitlements and the build log says in-app browser passkeys are off; the in-app browser then has no Touch ID passkeys and no passkey bridge. Builds are signed, not notarised, as Noli's were (port plan, section 8.5).

An environment **`release-signing`** (**Settings → Environments**) with yourself as required reviewer, deployments limited to tags `v*.*.*`, and two environment secrets. Noli's names are kept so its existing key moves unchanged:

| Secret                               | Holds                                                                                                 |
| ------------------------------------ | ----------------------------------------------------------------------------------------------------- |
| `TAURI_SIGNING_PRIVATE_KEY`          | The updater key in Tauri's format: base64 of the minisign secret-key file (key id `44A2B2BC677555B2`) |
| `TAURI_SIGNING_PRIVATE_KEY_PASSWORD` | Its password                                                                                          |

The updater key lives nowhere else in GitHub. Keep the offline backup.

An environment **`nightly-signing`** with no reviewer, deployments limited to the branch `qa`, and two environment secrets for the nightly key, which signs QA builds (see [QA builds](#qa-builds)):

| Secret                                 | Holds                                                                             |
| -------------------------------------- | --------------------------------------------------------------------------------- |
| `NIGHTLY_SIGNING_PRIVATE_KEY`          | The nightly key in the same format as the release key (key id `3A0C0877F8F04881`) |
| `NIGHTLY_SIGNING_PRIVATE_KEY_PASSWORD` | Its password                                                                      |

`node scripts/sign-update-payload.ts generate` makes a key in this format. Only nightly installs trust the nightly key, and only stable installs trust the release key, so neither can sign an update for the other.

An environment **`canary-signing`** with no reviewer, deployments limited to the branch `canary`, and two environment secrets for the Canary key, which signs Canary builds (see [Canary builds](#canary-builds)):

| Secret                                | Holds                                                                            |
| ------------------------------------- | -------------------------------------------------------------------------------- |
| `CANARY_SIGNING_PRIVATE_KEY`          | The Canary key in the same format as the release key (key id `FA6D63A0AAE7A4ED`) |
| `CANARY_SIGNING_PRIVATE_KEY_PASSWORD` | Its password                                                                     |

Only Canary installs trust `CANARY_PUBLIC_KEY` and read `canary-` prereleases. Stable and Nightly installs never see or accept Canary builds.

## Cutting a release

1. On the commit to release, set the same `X.Y.Z` in `apps/server/package.json` and `apps/desktop/package.json`, and land it.
2. Write the notes in `docs/releases/vX.Y.Z.md`, naming the upstream version the release is based on and what Noli adds, changes and leaves out, and land them with the version. Then push an annotated tag with them: `git tag -a vX.Y.Z --cleanup=whitespace -F docs/releases/vX.Y.Z.md && git push origin vX.Y.Z`. The tag message becomes the release notes; the Version job refuses a lightweight tag or an empty message before anything builds. Without `--cleanup=whitespace` git drops every line that starts with `#`, which is every heading.
3. The `model-data` job first fetches, once for every build, the newest publisher-signed model-data snapshot from `raw.githubusercontent.com` and verifies it against the pinned key (`scripts/benchmarks-prepare.ts`); without network access to it, the release fails. The workflow then builds the AppImage and desktop `.deb`, the dmg and `.app.tar.gz`, and the headless archives, each on its own CPU, and smoke-runs the archives. It qualifies the exact AppImages and the exact `.app.tar.gz` files: on each system an older build (the highest lower stable tag that carries this updater, else this source as `0.0.0`) updates itself to it on a loopback feed. The `linux-packages` jobs then repackage the AppImage and the Linux archive as the Flatpak and the headless `.deb` (see [Linux packages](#linux-packages)). The `windows` jobs wait for the Linux archive, which the Windows app carries for WSL; `windows-check` installs and opens the result, and runs the headless archive as a standard user to see Noli Mesh answer over its named pipe ([`scripts/smoke-windows-mesh.ps1`](../../scripts/smoke-windows-mesh.ps1)): the runner itself is elevated, which the Mesh helper refuses. [`scripts/smoke-windows-service.ps1`](../../scripts/smoke-windows-service.ps1) installs, restarts and removes the background service. On x86-64, which has a Docker engine, [`scripts/smoke-windows-docker.ts`](../../scripts/smoke-windows-docker.ts) drives real containers through an agent's guarded connection.
4. Approve the `release-signing` deployment. The job signs the AppImages, the macOS updater archives, the Windows installers and the headless archives, writes `noli-updater.json` (verified against the pinned production key) and `SHA256SUMS`. Everything else (the dmgs, the Flatpaks and the `.deb`s) is not an updater payload: `SHA256SUMS` covers it, and it gets no minisign signature.
5. The publish job creates a draft, downloads its assets again, checks `SHA256SUMS`, verifies the manifest, matches the digest of each AppImage, `.app.tar.gz` and Windows installer and archive to its passing qualification report, then publishes. It is marked latest only if it is newer than the current latest release.

A failed run leaves at most a draft. Delete the draft before running it again.

## Linux packages

All are standalone downloads, for x86-64 and ARM: there is no Flathub listing, Flatpak remote or apt repository, so users install each release's file by hand.

- **`Noli_<v>_<x86_64|aarch64>.flatpak`**, app id `codes.noli.Noli`. [`scripts/package-flatpak.ts`](../../scripts/package-flatpak.ts) unpacks the qualified AppImage into `/app/noli` and the headless archive into `/app/lib/noli`, adds the files of `org.electronjs.Electron2.BaseApp` (zypak, which Chromium's sandbox needs inside Flatpak) and the files in [`packaging/flatpak`](../../packaging/flatpak), and runs `flatpak build-finish`, `build-export --disable-sandbox` and `build-bundle` with no flatpak-builder and no privileges. The runtime is `org.freedesktop.Platform` 25.08; move it and the BaseApp branch together. The app runs its server on the host with `flatpak-spawn --host` ([`FlatpakHost.ts`](../../apps/desktop/src/flatpak/FlatpakHost.ts)), so the bundle grants host access and its metainfo says it is not a sandbox; Flathub would not accept it as it is.
- **`Noli_<v>_<amd64|arm64>.deb`**, package `noli`, the desktop app, packed by electron-builder from the same build as the AppImage. Its scripts in [`packaging/deb`](../../packaging/deb) are electron-builder's without the `/usr/bin/noli` link, which belongs to `noli-server`. Both packages can be installed together.
- **`noli-server_<v>_<amd64|arm64>.deb`**, the headless server only. [`scripts/package-deb.ts`](../../scripts/package-deb.ts) unpacks the archive to `/usr/lib/noli` without `install.sh`, links `/usr/bin/noli`, and takes `Depends` from `dpkg-shlibdeps` plus `git` and `ca-certificates`. It has no maintainer scripts and enables no service; `noli service install` writes a unit that runs `/usr/bin/noli`, and `noli update` refuses and points at apt.

The job installs the Flatpak and the headless `.deb`: the Flatpak into the runner's user installation (`flatpak run --command=/app/lib/noli/noli codes.noli.Noli --version`, `appstreamcli validate`, `desktop-file-validate`), the `.deb` with apt (`noli --version`, the `noli update --check` refusal, and `systemd-analyze verify` on the unit `noli service install` writes). It does not start the desktop app; the `linux` job does, from the desktop `.deb`.

To build them locally, install `flatpak` and `dpkg-dev`, add Flathub to a Flatpak installation, install `org.freedesktop.Platform//25.08` and `org.electronjs.Electron2.BaseApp//25.08` into it, then run both scripts on a machine of the target's CPU against a built AppImage and archive (without flags they print the ones they need). `FLATPAK_USER_DIR` points every `flatpak --user` command at a scratch installation. Zypak starts Chromium's sandboxed processes through the Flatpak portal, which only sees the real installations: in a scratch one, start the Electron binary directly with `flatpak run --command=/app/noli/noli codes.noli.Noli --no-sandbox`.

## Dry run

Push any commit to `release-dry-run`, for example `git push origin HEAD:release-dry-run`. The whole pipeline runs at the package version with a throwaway minisign key generated in the job, outside `release-signing`. The release files (`release-assets-dry-run`), the throwaway public key and the qualification reports are left as workflow artifacts. No release step runs. The macOS build is signed when the Apple secrets exist.

## QA builds

To get something to test by hand, move `qa` to any commit, for example `git push -f origin origin/staging:qa`. Nothing merges into `qa`; it only points at the commit to build. [`.github/workflows/qa.yml`](../../.github/workflows/qa.yml) builds the Linux x64 AppImage and headless archive, the signed macOS arm64 dmg and updater archive, and the Windows x64 installer and headless archive and publishes them as a prerelease tagged `qa-X.Y.Z-nightly.YYYYMMDD.N`, keeping the newest ten. Once the workflow is on `main`, **Run workflow** in Actions builds any branch without moving `qa`.

QA builds stay on those three systems because they are the machines the owner runs them on; the limit does not apply to releases. A QA build skips the test suites, the update qualification, the macOS headless archive, the Linux packages and the Windows install checks, so it takes minutes rather than the full release. The nightly version brands it "Noli (Nightly)" and sorts it below `X.Y.Z`. It still shares the stable app's data directory, so a migration it runs is one-way.

A build of `qa` is also an update for nightly installs. Its `sign` job, in the `nightly-signing` environment, signs the AppImage, the macOS updater archive, the Windows installer and the Linux and Windows headless archives with the nightly key and publishes `noli-updater.json` with them. A running QA build reads the release list and is offered the highest-versioned signed `qa-` prerelease; stable releases are not offered to it. Stable installs read only `/releases/latest`, which excludes prereleases, and trust only the release key, and the CLI resolvers read only `v` tags, so a QA build reaches none of them. A manual run from another branch is published without updater files and is never offered. A QA build installed before this updater existed runs the old one, which only looks for stable releases: install the first signed QA build by hand.

## Canary builds

To test commits rapidly without prompting Nightly (`qa`) users to update or touching Stable/Nightly `~/.noli` data, move `canary` to any commit, for example `git push -f origin origin/staging:canary`. Nothing merges into `canary`; it only points at the commit to build. [`.github/workflows/canary.yml`](../../.github/workflows/canary.yml) builds the same three targets as `qa.yml` — Linux x64 AppImage and headless archive, Developer ID signed macOS arm64 dmg and updater archive, and Windows x64 installer and headless archive — and publishes them as a signed prerelease tagged `canary-X.Y.Z-canary.YYYYMMDD.N`, keeping the newest ten. Once `canary.yml` is on `main`, **Run workflow** in Actions builds any branch without moving `canary`; off-branch manual runs produce downloadable workflow artifacts only and never publish or prune prereleases. A branch cut before `canary.yml` landed builds nothing when pushed to `canary`.

Canary versions (`X.Y.Z-canary.YYYYMMDD.N`) must be strictly higher than the highest previously published signed `canary-*` prerelease so clients will offer the new build; both the `version` and serialized `publish` jobs fail if a lower `package.json` base version is pushed.

Canary builds are branded **"Noli (Canary)"** and run completely side-by-side with Stable and Nightly:

- **Home & state:** `~/.noli-canary` (override with `NOLI_CANARY_HOME`, never `NOLI_HOME`; Canary refuses to open or write inside `~/.noli`), separate Electron `userData` (`noli-canary`), separate Windows update journal (`%LOCALAPPDATA%\noli-canary`), default server port `3774`, and `noli-canary://` URL scheme (macOS Canary does not register `noli://`, `http://`, or `https://`).
- **App & installer identity:** macOS bundle `Noli (Canary).app` (`codes.noli.canary`), Linux `StartupWMClass` `com.noli.Noli.Canary`, separate KDE/Hyprland SnapShot helper paths (`~/.local/share/noli-canary/`), and a dedicated Windows NSIS installer GUID (`96ae7143-850d-5dbf-b1e5-12a94eb2b637`) and install folder (`%LOCALAPPDATA%\Programs\noli-canary`).
- **Headless CLI & services:** `~/.local/bin/noli-canary` (`noli-canary.cmd` on Windows), `~/.local/lib/noli-canary/`, `noli-canary.service` (systemd), `codes.noli.canary.server` (launchd), and `Noli Canary server <SID>` (Windows Task Scheduler).
- **Known v1 caveats:** macOS in-app browser passkeys stay off unless `MACOS_CANARY_PROVISIONING_PROFILE` is provisioned for `codes.noli.canary`; GNOME Wayland extension window capture is disabled on Canary to avoid conflicting with Stable's GNOME extension; Canary handles `noli-canary://join#…` friend invitations directly, but web share/invite landing pages still emit `noli://` links (paste invite links in Friends when running Canary without Stable); pairing a Canary instance with a production fleet still syncs settings/accounts if fleet sync is enabled; managed policy fails Canary updates closed when `updates.mode === "off"` or `updates.allowNightly === false`.

## Rotating the updater key

Every installed build pins the public key (`PRODUCTION_PUBLIC_KEY` in [`packages/shared/src/updateManifest.ts`](../../packages/shared/src/updateManifest.ts)), so a new key cannot be delivered by an update signed with it. To rotate:

1. Generate a new password-protected key in Tauri's format, for example with `tauri signer generate`, and back it up offline.
2. Release once more with the old key, with the new public key pinned in that build.
3. Replace both `release-signing` secrets. Releases after that are signed with the new key.

The nightly and Canary keys rotate the same way, with `NIGHTLY_PUBLIC_KEY` / `nightly-signing` or `CANARY_PUBLIC_KEY` / `canary-signing`. That one build pins the new key but is signed with the old one, so its `sign` job must pass the old public key to both `update-manifest.ts` commands with `--public-key`. Losing the nightly or Canary key only costs installing one build by hand.

If the old key is lost or compromised, step 2 is impossible: pin the new key, release, and every install must be upgraded by hand once. Say so in that release's notes.

## Running the macOS jobs on your own Mac

The macOS jobs (checks' package checks, the QA signed build, the release's Apple silicon build and promotion's macOS leg) run on hosted `macos-latest` / `macos-15` unless the `MACOS_RUNNER` repository variable is set to a JSON `runs-on`, such as `["self-hosted","macOS","ARM64","noli-mac"]`, and the run is the owner's: pushed, merged, tagged or opened by the repository owner from this repository. Forks, bots and anyone else always run hosted, so their code never reaches the Mac.

- Register the Mac as a repository runner with the label `noli-mac` (Settings → Actions → Runners, or `gh api -X POST repos/Noli-HQ/noli/actions/runners/registration-token`), then `gh variable set MACOS_RUNNER --body '["self-hosted","macOS","ARM64","noli-mac"]'`. `gh variable delete MACOS_RUNNER` goes back to hosted. Run it as a service (`./svc.sh install && ./svc.sh start`) so it survives reboots.
- The Mac needs Xcode (or its command line tools) and `rustup`; the jobs install Node, pnpm and the Rust target themselves. Give the runner its own tool cache: `AGENT_TOOLSDIRECTORY` and `RUNNER_TOOL_CACHE` in its `.env`, pointing inside the runner directory.
- One runner takes one job at a time, so macOS jobs queue behind each other.
- The signed builds import the Developer ID certificate into a temporary keychain under the job's temp directory, add it to the user's keychain search list and delete it when the job ends. A job killed mid-build can leave that entry in the list: `security list-keychains -d user` shows it, and `security list-keychains -d user -s login.keychain-db` resets it.

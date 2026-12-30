!include "StrFunc.nsh"
!ifdef BUILD_UNINSTALLER
  ${UnStrRep}
  !define NoliStrRep '${UnStrRep}'
!else
  ${StrRep}
  !define NoliStrRep '${StrRep}'
  Var noliAppWasRunning
!endif

!macro customAppRunningMessages
  !ifndef BUILD_UNINSTALLER
    StrCpy $noliAppWasRunning 1
  !endif
  Push $0
  Push $1
  ${If} $IsPowerShellAvailable == 0
    System::Call 'kernel32::SetEnvironmentVariable(t "NOLI_INSTALL_DIR", t "$INSTDIR")'
    nsExec::ExecToStack /TIMEOUT=${POWERSHELL_TIMEOUT_MS} `"$PowerShellPath" -NoProfile -NonInteractive -C "Get-CimInstance -ClassName Win32_Process | Where-Object { $$_.ExecutablePath -and [IO.Path]::GetDirectoryName($$_.ExecutablePath) -eq $$env:NOLI_INSTALL_DIR } | ForEach-Object { [IO.Path]::GetFileNameWithoutExtension($$_.ExecutablePath) } | Where-Object { $$_ -in 'Noli (Alpha)', 'Noli (Beta)', 'Noli (Nightly)' } | Select-Object -First 1 | ForEach-Object { [Console]::Write($$_) }"`
    Pop $0
    Pop $1
    System::Call 'kernel32::SetEnvironmentVariable(t "NOLI_INSTALL_DIR", p 0)'
    ${If} $0 == 0
      ${If} $1 == "Noli (Alpha)"
      ${OrIf} $1 == "Noli (Beta)"
      ${OrIf} $1 == "Noli (Nightly)"
        ${NoliStrRep} $appRunningMessage $appRunningMessage "${PRODUCT_NAME}" $1
        ${NoliStrRep} $appClosingMessage $appClosingMessage "${PRODUCT_NAME}" $1
        ${NoliStrRep} $appCannotBeClosedMessage $appCannotBeClosedMessage "${PRODUCT_NAME}" $1
      ${EndIf}
    ${EndIf}
  ${EndIf}
  Pop $1
  Pop $0
!macroend

!macro customInstall
  !ifndef DO_NOT_CREATE_START_MENU_SHORTCUT
    ${IfNot} ${FileExists} "$newStartMenuLink"
      !insertmacro createMenuDirectory
      CreateShortCut "$newStartMenuLink" "$appExe" "" "$appExe" 0 "" "" "${APP_DESCRIPTION}"
      ClearErrors
      WinShell::SetLnkAUMI "$newStartMenuLink" "${APP_ID}"
    ${EndIf}
  !endif

  # Allow inbound LAN Mesh (TCP + mDNS) on Private/Domain profiles only when elevated.
  UserInfo::GetAccountType
  Pop $0
  ${If} $0 == "Admin"
    nsExec::ExecToLog `"$SYSDIR\netsh.exe" advfirewall firewall delete rule name="${PRODUCT_NAME} Mesh (LAN TCP)"`
    nsExec::ExecToLog `"$SYSDIR\netsh.exe" advfirewall firewall delete rule name="${PRODUCT_NAME} Mesh (LAN mDNS)"`
    nsExec::ExecToLog `"$SYSDIR\netsh.exe" advfirewall firewall add rule name="${PRODUCT_NAME} Mesh (LAN TCP)" dir=in action=allow program="$INSTDIR\resources\mesh\noli-mesh.exe" protocol=TCP profile=private,domain enable=yes`
    nsExec::ExecToLog `"$SYSDIR\netsh.exe" advfirewall firewall add rule name="${PRODUCT_NAME} Mesh (LAN mDNS)" dir=in action=allow program="$INSTDIR\resources\mesh\noli-mesh.exe" protocol=UDP localport=5353 profile=private,domain enable=yes`
  ${EndIf}

  # The template relaunches after a silent install only with --force-run, which WinGet does not pass.
  # With --updated the app's own helper starts the new version, once it has checked the files.
  ${If} ${Silent}
  ${AndIfNot} ${isForceRun}
  ${AndIfNot} ${isUpdated}
  ${AndIf} $noliAppWasRunning == 1
    HideWindow
    ${StdUtils.ExecShellAsUser} $0 "$launchLink" "open" ""
  ${EndIf}
!macroend

# The template's own handling, except that nothing waits for a click in a silent install, where
# nobody may be at the machine, and that an update never continues over a version it could not remove.
!macro noliCheckUninstall
  ${If} ${Errors}
    DetailPrint `Uninstall was not successful. Not able to launch uninstaller!`
    ${If} ${isUpdated}
      SetErrorLevel 2
      Quit
    ${EndIf}
  ${ElseIf} $R0 != 0
    MessageBox MB_OK|MB_ICONEXCLAMATION "$(uninstallFailed): $R0" /SD IDOK
    DetailPrint `Uninstall was not successful. Uninstaller error code: $R0.`
    SetErrorLevel 2
    Quit
  ${EndIf}
!macroend

!macro customUnInstall
  UserInfo::GetAccountType
  Pop $0
  ${If} $0 == "Admin"
    nsExec::ExecToLog `"$SYSDIR\netsh.exe" advfirewall firewall delete rule name="${PRODUCT_NAME} Mesh (LAN TCP)"`
    nsExec::ExecToLog `"$SYSDIR\netsh.exe" advfirewall firewall delete rule name="${PRODUCT_NAME} Mesh (LAN mDNS)"`
  ${EndIf}
!macroend

!macro customUnInstallCheck
  !insertmacro noliCheckUninstall
!macroend

!macro customUnInstall
  UserInfo::GetAccountType
  Pop $0
  ${If} $0 == "Admin"
    nsExec::ExecToLog `"$SYSDIR\netsh.exe" advfirewall firewall delete rule name="${PRODUCT_NAME} Mesh (LAN TCP)"`
    nsExec::ExecToLog `"$SYSDIR\netsh.exe" advfirewall firewall delete rule name="${PRODUCT_NAME} Mesh (LAN mDNS)"`
  ${EndIf}
!macroend

!macro customUnInstallCheckCurrentUser
  !insertmacro noliCheckUninstall
!macroend

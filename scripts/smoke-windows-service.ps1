# Installs Noli's background service from the headless archive as this user, sees it start, restarts
# it and removes it. For a disposable machine: the service uses the user's default Noli home.
param([Parameter(Mandatory = $true)][string]$Archive)
$ErrorActionPreference = 'Continue'
$scratch = Join-Path $env:RUNNER_TEMP ('noli-service-' + [Guid]::NewGuid().ToString('N').Substring(0, 8))
New-Item -ItemType Directory -Path $scratch | Out-Null
& "$env:SystemRoot\System32\tar.exe" -xf (Resolve-Path $Archive).Path -C $scratch
if ($LASTEXITCODE -ne 0) { throw 'Cannot unpack the archive' }
$noli = (Get-ChildItem "$scratch\noli-*\noli.exe").FullName

function Invoke-Service([string]$verb) {
    $text = (& $noli service $verb 2>&1 | Out-String).Trim()
    Write-Host "> noli service $verb`n$text"
    if ($LASTEXITCODE -ne 0) { throw "noli service $verb exited $LASTEXITCODE" }
    return $text
}
function Get-ServerProcesses {
    Get-Process -Name noli, noli-mesh -ErrorAction SilentlyContinue | Where-Object { $_.Path -like "$scratch\*" }
}
function Assert-ServiceProcessesExited([System.Diagnostics.Process[]]$Processes, [string]$Action) {
    $ErrorActionPreference = 'Stop'
    # The home lock can be released before the server and its Mesh helper finish exiting.
    foreach ($process in $Processes) {
        if (-not $process.WaitForExit(10000)) {
            throw "$($process.ProcessName) (PID $($process.Id)) still runs after $Action"
        }
    }
}
function Wait-Running {
    for ($attempt = 0; $attempt -lt 30; $attempt++) {
        if ((Invoke-Service 'status') -match 'Running: yes') { return $true }
        Start-Sleep -Seconds 1
    }
    return $false
}

try {
    Invoke-Service 'install' | Out-Null
    # Task Scheduler runs it only in an interactive sign-in, which a hosted runner may not have.
    if (Wait-Running) {
        $before = @(Get-ServerProcesses)
        Invoke-Service 'restart' | Out-Null
        Assert-ServiceProcessesExited $before 'a restart'
        if (-not (Wait-Running)) { throw 'The service did not come back after a restart' }
    } else {
        Write-Host '::warning::The scheduled task was registered but did not start in this session'
        & "$env:SystemRoot\System32\schtasks.exe" /Query /TN "Noli server $(([Security.Principal.WindowsIdentity]::GetCurrent()).User.Value)" /V /FO LIST
    }
} finally {
    Invoke-Service 'uninstall' | Out-Null
}
Assert-ServiceProcessesExited @(Get-ServerProcesses) 'the service was removed'
if ((Invoke-Service 'status') -notmatch 'not installed') { throw 'The service is still installed' }

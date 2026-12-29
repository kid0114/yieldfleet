# Native Windows installer. User configuration is never overwritten or purged.
[CmdletBinding()]
param(
    [ValidateSet('standalone', 'agy-plugin')]
    [string]$Mode = 'standalone',
    [switch]$DryRun,
    [switch]$Uninstall,
    [ValidatePattern('^[A-Za-z0-9][A-Za-z0-9_-]*$')]
    [string]$CliName = 'yf'
)

$ErrorActionPreference = 'Stop'
$Source = [IO.Path]::GetFullPath($PSScriptRoot)
if (-not $env:USERPROFILE) { throw 'USERPROFILE must be set.' }
$UserHome = [IO.Path]::GetFullPath($env:USERPROFILE)
$BinDir = Join-Path $UserHome '.local/bin'
if ($Mode -eq 'agy-plugin') {
    $Target = Join-Path $UserHome '.gemini/config/plugins/agy-fleet'
    $ConfigDir = Join-Path $UserHome '.gemini/config'
} else {
    $DataHome = if ($env:XDG_DATA_HOME) { $env:XDG_DATA_HOME } else { Join-Path $UserHome '.local/share' }
    $ConfigHome = if ($env:XDG_CONFIG_HOME) { $env:XDG_CONFIG_HOME } else { Join-Path $UserHome '.config' }
    $Target = Join-Path $DataHome 'yieldfleet'
    $ConfigDir = Join-Path $ConfigHome 'yieldfleet'
}
$Target = [IO.Path]::GetFullPath($Target)
$ConfigDir = [IO.Path]::GetFullPath($ConfigDir)
$MarkerPath = Join-Path $Target '.agy-fleet-install.json'
$SelfTarget = $Source.TrimEnd('\', '/') -ieq $Target.TrimEnd('\', '/')
$InstallKind = if ($SelfTarget) { 'in_place' } else { 'managed_copy' }
$RuntimeItems = @('bin', 'defaults', 'scripts', 'static', 'docs', 'rules', 'skill-templates',
                  'hooks.json', 'plugin.json', 'install.sh', 'install.ps1', 'LICENSE')
$Utf8 = New-Object System.Text.UTF8Encoding($false)

function Save-Text([string]$Path, [string]$Text) {
    [IO.File]::WriteAllText($Path, $Text, $Utf8)
}

function Invoke-Change([string]$Description, [scriptblock]$Action) {
    if ($DryRun) { Write-Host "DRY-RUN: $Description" } else { & $Action }
}

function Assert-NoLink([string]$Path) {
    if (Test-Path -LiteralPath $Path) {
        $Item = Get-Item -LiteralPath $Path -Force
        if ($Item.Attributes -band [IO.FileAttributes]::ReparsePoint) {
            throw "Refusing redirected install path: $Path"
        }
    }
}

function Copy-Runtime([string]$From, [string]$To) {
    $Item = Get-Item -LiteralPath $From -Force
    if ($Item.Attributes -band [IO.FileAttributes]::ReparsePoint) { return }
    if ($Item.PSIsContainer) {
        if ($Item.Name -in @('.git', '__pycache__', 'node_modules')) { return }
        New-Item -ItemType Directory -Path $To -Force | Out-Null
        foreach ($Child in Get-ChildItem -LiteralPath $From -Force) {
            Copy-Runtime $Child.FullName (Join-Path $To $Child.Name)
        }
    } elseif ($Item.Extension -ne '.pyc') {
        Copy-Item -LiteralPath $From -Destination $To -Force
    }
}

# Resolve and verify the actual interpreter, avoiding Windows' Store alias.
$Python = $null
foreach ($Candidate in @(@('py', '-3'), @('python3'), @('python'))) {
    $Command = Get-Command $Candidate[0] -ErrorAction SilentlyContinue
    if (-not $Command) { continue }
    $Prefix = @($Candidate | Select-Object -Skip 1)
    try {
        $Found = & $Command.Source @Prefix -c 'import sys; sys.exit(1) if sys.version_info < (3,9) else print(sys.executable)' 2>$null
        if ($LASTEXITCODE -eq 0 -and $Found) {
            $Python = ([string]($Found | Select-Object -Last 1)).Trim()
            break
        }
    } catch { continue }
}
if (-not $Python) { throw 'Python 3.9+ is required. Install Python for Windows and enable its launcher or PATH entry.' }
Write-Host "Python: $Python"

$Bash = & $Python -B -X utf8 -c 'import sys; sys.path.insert(0,sys.argv[1]); import fleet_compat; print(fleet_compat.find_git_bash() or str())' (Join-Path $Source 'scripts')
if ($LASTEXITCODE -ne 0) { throw 'Could not check Git Bash availability.' }
if (-not $Bash) {
    Write-Warning 'Git Bash was not found. Native commands work without Bash; yf run and agent delegation require Git for Windows (or AGY_GIT_BASH).'
}

function Get-CanonicalPath([string]$Path) {
    $Resolved = & $Python -B -X utf8 -c 'import os,sys; print(os.path.realpath(sys.argv[1]))' $Path
    if ($LASTEXITCODE -ne 0) { throw "Could not resolve install path: $Path" }
    return ([string]$Resolved).TrimEnd('\', '/')
}

function Test-PathWithin([string]$Child, [string]$Parent) {
    return ($Child -ieq $Parent -or
        $Child.StartsWith($Parent + [IO.Path]::DirectorySeparatorChar, [StringComparison]::OrdinalIgnoreCase))
}

$CanonicalTarget = Get-CanonicalPath $Target
$CanonicalConfig = Get-CanonicalPath $ConfigDir
# Plugin runtimes intentionally live beneath .gemini/config; standalone data
# must be disjoint from config. Refuse unsafe legacy uninstalls as well.
if ((Test-PathWithin $CanonicalConfig $CanonicalTarget) -or
    ($Mode -eq 'standalone' -and (Test-PathWithin $CanonicalTarget $CanonicalConfig))) {
    throw "Runtime and configuration directories overlap: '$Target' and '$ConfigDir'. Refusing install/uninstall to preserve user configuration."
}

Assert-NoLink $Target
$TargetPrefix = $Target.TrimEnd('\', '/') + [IO.Path]::DirectorySeparatorChar
if (-not $SelfTarget -and $Source.StartsWith($TargetPrefix, [StringComparison]::OrdinalIgnoreCase)) {
    throw 'The install target is an ancestor of the source checkout.'
}
$Marker = $null
if (Test-Path -LiteralPath $MarkerPath) {
    $Marker = Get-Content -LiteralPath $MarkerPath -Raw | ConvertFrom-Json
    if ($Marker.app -ne 'yieldfleet' -or $Marker.mode -ne $Mode) {
        throw 'The existing ownership marker belongs to another install.'
    }
    if ($Marker.config_dir -and
        (Test-PathWithin (Get-CanonicalPath ([string]$Marker.config_dir)) $CanonicalTarget)) {
        throw 'The recorded user configuration overlaps the runtime; refusing install/uninstall to preserve it.'
    }
}
if (-not $SelfTarget -and (Test-Path -LiteralPath $Target) -and -not $Marker) {
    if (-not (Test-Path -LiteralPath $Target -PathType Container) -or
        @(Get-ChildItem -LiteralPath $Target -Force).Count -gt 0) {
        throw "Refusing unmanaged install target: $Target"
    }
}
$PreserveTarget = $SelfTarget -or ($Marker -and $Marker.install_kind -eq 'in_place') -or
    (Test-Path -LiteralPath (Join-Path $Target '.git'))
$Names = @($CliName, 'aw') | Select-Object -Unique
$LauncherPaths = @($Names | ForEach-Object { Join-Path $BinDir ($_ + '.cmd') })
$OldLaunchers = @()
if ($Marker -and $Marker.PSObject.Properties['windows_launchers']) { $OldLaunchers = @($Marker.windows_launchers) }
$OwnershipTag = "rem YieldFleet runtime: $Target"

function Remove-OwnedLauncher([string]$Path) {
    # Never delete a replaced user launcher, even if an old marker names it.
    if ([IO.Path]::GetDirectoryName($Path) -ine $BinDir) { return }
    if (Test-Path -LiteralPath $Path -PathType Leaf) {
        Assert-NoLink $Path
        $Lines = @(Get-Content -LiteralPath $Path)
        if ($Lines -contains $OwnershipTag) {
            Invoke-Change "remove $Path" { Remove-Item -LiteralPath $Path -Force }
        }
    }
}

$SkillPath = Join-Path $UserHome '.gemini/config/skills/fleet/SKILL.md'
$ManagedSkill = $false
if ($Marker -and $Marker.managed_skill -eq $SkillPath) { $ManagedSkill = $true }
if ($Uninstall) {
    foreach ($Launcher in $OldLaunchers) { Remove-OwnedLauncher ([string]$Launcher) }
    if ($ManagedSkill -and (Test-Path -LiteralPath $SkillPath)) {
        $Template = Join-Path $Target 'skill-templates/fleet/SKILL.md'
        if ((Test-Path -LiteralPath $Template) -and
            (Get-Content -LiteralPath $SkillPath -Raw) -ceq (Get-Content -LiteralPath $Template -Raw)) {
            Invoke-Change "remove managed skill $SkillPath" { Remove-Item -LiteralPath $SkillPath -Force }
        }
    }
    if ($Marker) {
        $Panel = Join-Path $Target 'scripts/fleet-panel.py'
        if (Test-Path -LiteralPath $Panel) {
            Invoke-Change 'stop the installed dashboard' { & $Python -X utf8 $Panel stop --json | Out-Null }
        }
        if ($PreserveTarget) {
            Write-Warning 'The installed runtime is a source checkout; source files and hooks are preserved. Move the checkout out of the plugins directory to unregister it.'
        } else {
            Invoke-Change "remove managed runtime $Target" { Remove-Item -LiteralPath $Target -Recurse -Force }
        }
    }
    Write-Host "User configuration preserved: $ConfigDir"
    return
}

if (-not $SelfTarget -and $PreserveTarget) {
    throw "Refusing to overwrite a source checkout: $Target"
}

foreach ($Launcher in $LauncherPaths) {
    Assert-NoLink $Launcher
    if ((Test-Path -LiteralPath $Launcher) -and
        -not (@(Get-Content -LiteralPath $Launcher) -contains $OwnershipTag)) {
        throw "Refusing to overwrite unmanaged launcher: $Launcher"
    }
}
$SkillSource = Join-Path $Source 'skill-templates/fleet/SKILL.md'
if ($Mode -eq 'agy-plugin' -and (Test-Path -LiteralPath $SkillSource)) {
    Assert-NoLink $SkillPath
    if ((Test-Path -LiteralPath $SkillPath) -and -not $ManagedSkill -and
        (Get-Content -LiteralPath $SkillSource -Raw) -cne (Get-Content -LiteralPath $SkillPath -Raw)) {
        throw "Refusing to overwrite unmanaged skill: $SkillPath"
    }
}
foreach ($Item in $RuntimeItems) { Assert-NoLink (Join-Path $Target $Item) }

Invoke-Change "install runtime into $Target (mode=$Mode)" {
    New-Item -ItemType Directory -Path $Target -Force | Out-Null
    if (-not $SelfTarget) {
        foreach ($Item in $RuntimeItems) {
            $From = Join-Path $Source $Item
            $To = Join-Path $Target $Item
            if (Test-Path -LiteralPath $To) { Remove-Item -LiteralPath $To -Recurse -Force }
            if (Test-Path -LiteralPath $From) { Copy-Runtime $From $To }
        }
    }
}

$Agents = Join-Path $ConfigDir 'agents.json'
if (-not (Test-Path -LiteralPath $Agents)) {
    Invoke-Change "seed $Agents" {
        New-Item -ItemType Directory -Path $ConfigDir -Force | Out-Null
        Copy-Item -LiteralPath (Join-Path $Source 'defaults/agents.example.json') -Destination $Agents
    }
} else {
    Write-Host "Preserved existing config: $Agents"
}

if ($Mode -eq 'agy-plugin') {
    # Antigravity discovers hooks.json inside each plugin. Use absolute native
    # Python commands, independent of the hook subprocess's working directory.
    Invoke-Change 'install native Antigravity hook commands' {
        $Hooks = Get-Content -LiteralPath (Join-Path $Source 'hooks.json') -Raw | ConvertFrom-Json
        function Convert-HookCommands($Node) {
            if ($null -eq $Node) { return }
            if ($Node -is [System.Collections.IEnumerable] -and $Node -isnot [string] -and $Node -isnot [pscustomobject]) {
                foreach ($Child in $Node) { Convert-HookCommands $Child }
            } elseif ($Node -is [pscustomobject]) {
                foreach ($Property in $Node.PSObject.Properties) {
                    if ($Property.Name -eq 'command' -and $Property.Value -match '^python3 (scripts/\S+)(.*)$') {
                        $Script = Join-Path $Target $Matches[1]
                        $Property.Value = '"' + $Python + '" -X utf8 "' + $Script + '"' + $Matches[2]
                    } else { Convert-HookCommands $Property.Value }
                }
            }
        }
        Convert-HookCommands $Hooks
        Save-Text (Join-Path $Target 'hooks.json') ($Hooks | ConvertTo-Json -Depth 30)
    }
    if (Test-Path -LiteralPath $SkillSource) {
        Invoke-Change "install fleet skill $SkillPath" {
            New-Item -ItemType Directory -Path (Split-Path $SkillPath) -Force | Out-Null
            Copy-Item -LiteralPath $SkillSource -Destination $SkillPath -Force
        }
        $ManagedSkill = $true
    }
}

Invoke-Change "install $($Names -join ', ') launchers in $BinDir" {
    New-Item -ItemType Directory -Path $BinDir -Force | Out-Null
    $LauncherScript = Join-Path $Target 'scripts/yf_win.py'
    $Launcher = @"
@echo off
$OwnershipTag
setlocal
if not defined AGY_FLEET_CLI_NAME set "AGY_FLEET_CLI_NAME=%~n0"
"$Python" -X utf8 "$LauncherScript" %*
exit /b %errorlevel%
"@
    foreach ($Path in $LauncherPaths) { Save-Text $Path $Launcher }
}
foreach ($Old in $OldLaunchers) {
    if ($Old -notin $LauncherPaths) { Remove-OwnedLauncher ([string]$Old) }
}

$UserPath = [Environment]::GetEnvironmentVariable('Path', 'User')
$PathEntries = @($UserPath -split ';' | Where-Object { $_ })
$HasBin = @($PathEntries | Where-Object {
    [Environment]::ExpandEnvironmentVariables($_).TrimEnd('\', '/') -ieq $BinDir.TrimEnd('\', '/')
}).Count -gt 0
if (-not $HasBin) {
    Invoke-Change "add $BinDir to User PATH" {
        $UpdatedPath = (@($PathEntries) + $BinDir) -join ';'
        [Environment]::SetEnvironmentVariable('Path', $UpdatedPath, 'User')
        $env:Path = $env:Path + [IO.Path]::PathSeparator + $BinDir
    }
}
Invoke-Change "write ownership marker $MarkerPath" {
    $Skill = if ($ManagedSkill) { $SkillPath } else { $null }
    $Record = [ordered]@{
        app = 'yieldfleet'; mode = $Mode; config_dir = $ConfigDir
        install_kind = $InstallKind
        managed_skill = $Skill; windows_launchers = @($LauncherPaths)
        cli_path = $LauncherPaths[0]; cli_installed = $true
    }
    Save-Text $MarkerPath ($Record | ConvertTo-Json -Depth 5)
}
Write-Host "Installed plan: $Mode; CLI: $CliName (aw alias). Open a new terminal, then run $CliName --help."

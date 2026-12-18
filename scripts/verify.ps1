[CmdletBinding()]
param(
    [ValidateSet('Debug', 'Release')]
    [string]$Configuration = 'Release',

    [switch]$LockedMode,

    [switch]$SkipTests
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

function Resolve-DotNet11 {
    $localRoot = Join-Path $env:LOCALAPPDATA 'Microsoft\dotnet'
    $localExe = Join-Path $localRoot 'dotnet.exe'

    $candidates = @()
    if (Test-Path -LiteralPath $localExe) {
        $candidates += [pscustomobject]@{ Exe = $localExe; Root = $localRoot }
    }

    $pathCmd = Get-Command dotnet -ErrorAction SilentlyContinue
    if ($null -ne $pathCmd -and -not [string]::IsNullOrWhiteSpace($pathCmd.Source)) {
        $pathExe = $pathCmd.Source
        if (-not ($candidates | Where-Object { $_.Exe -ieq $pathExe })) {
            $candidates += [pscustomobject]@{ Exe = $pathExe; Root = (Split-Path -Parent $pathExe) }
        }
    }

    foreach ($candidate in $candidates) {
        $sdks = & $candidate.Exe --list-sdks 2>$null
        if ($LASTEXITCODE -eq 0 -and ($sdks | Where-Object { $_ -match '^11\.0\.1\d*' })) {
            return $candidate
        }
    }

    throw "Unable to locate .NET 11.0.101 (or 11.0.1xx patch) SDK in '$localExe' or PATH. Install .NET 11.0.101 per global.json before running verify.ps1."
}

$repoRoot = Split-Path -Parent $PSScriptRoot
$solutionPath = Join-Path $repoRoot 'Crawler.Framework.slnx'

if (-not (Test-Path -LiteralPath $solutionPath)) {
    throw "Solution file not found: $solutionPath"
}

$resolved = Resolve-DotNet11
$dotnet = $resolved.Exe

# Ensure child processes (testhost / vstest / generators) resolve the same .NET 11 installation.
$env:DOTNET_ROOT = $resolved.Root
if (-not (($env:PATH -split ';') -contains $resolved.Root)) {
    $env:PATH = "$($resolved.Root);$env:PATH"
}

Write-Host "Using dotnet: $dotnet"
$sdkVersion = & $dotnet --version
if ($LASTEXITCODE -ne 0) {
    throw "Failed to query dotnet --version (exit code $LASTEXITCODE)."
}
Write-Host "Active SDK version (per global.json): $sdkVersion"

Push-Location -LiteralPath $repoRoot
try {
    $restoreArgs = @('restore', $solutionPath)
    if ($LockedMode -or $env:CI -eq 'true') {
        $restoreArgs += '--locked-mode'
    }

    Write-Host "`n==> dotnet $($restoreArgs -join ' ')"
    & $dotnet @restoreArgs
    if ($LASTEXITCODE -ne 0) {
        throw "dotnet restore failed with exit code $LASTEXITCODE."
    }

    $buildArgs = @('build', $solutionPath, '-c', $Configuration, '--no-restore')
    Write-Host "`n==> dotnet $($buildArgs -join ' ')"
    & $dotnet @buildArgs
    if ($LASTEXITCODE -ne 0) {
        throw "dotnet build failed with exit code $LASTEXITCODE."
    }

    if (-not $SkipTests) {
        $testArgs = @('test', $solutionPath, '-c', $Configuration, '--no-build', '--verbosity', 'normal')
        Write-Host "`n==> dotnet $($testArgs -join ' ')"
        & $dotnet @testArgs
        if ($LASTEXITCODE -ne 0) {
            throw "dotnet test failed with exit code $LASTEXITCODE."
        }
    }

    Write-Host "`nVerification succeeded ($Configuration)."
}
finally {
    Pop-Location
}

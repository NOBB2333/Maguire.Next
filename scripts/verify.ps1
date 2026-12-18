[CmdletBinding()]
param(
    [ValidateSet('Debug', 'Release')]
    [string]$Configuration = 'Release',

    [switch]$LockedMode,

    [switch]$AllowUnlockedRestore,

    [switch]$SkipTests,

    [switch]$SkipSampleSmoke
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

function Resolve-DotNet11 {
    $candidates = @()
    $localExe = $null
    if (-not [string]::IsNullOrWhiteSpace($env:LOCALAPPDATA)) {
        $localRoot = Join-Path $env:LOCALAPPDATA 'Microsoft\dotnet'
        $localExe = Join-Path $localRoot 'dotnet.exe'
        if (Test-Path -LiteralPath $localExe) {
            $candidates += [pscustomobject]@{ Exe = $localExe; Root = $localRoot }
        }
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

# Ensure child processes (testhost / vstest / generators / WorkloadServer) resolve the same .NET 11 installation.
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
    # Gate 1: Fixed 30 .csproj governance verification (TECHNICAL-SPEC.md §2.1).
    Write-Host "`n==> Gate 1: Verify fixed 30 .csproj count"
    $diskProjects = @(Get-ChildItem -Path $repoRoot -Filter '*.csproj' -Recurse |
        Where-Object { $_.FullName -notmatch '\\(\.git|bin|obj)\\' })
    if ($diskProjects.Count -ne 30) {
        throw "Governance gate failed: expected exactly 30 .csproj files on disk, found $($diskProjects.Count)."
    }

    [xml]$slnxXml = Get-Content -LiteralPath $solutionPath -Raw
    $slnxProjects = @($slnxXml.SelectNodes('//Project'))
    if ($slnxProjects.Count -ne 30) {
        throw "Governance gate failed: expected exactly 30 <Project> entries in Crawler.Framework.slnx, found $($slnxProjects.Count)."
    }
    Write-Host "    CSPROJ_COUNT = 30 (disk & slnx verified)"

    # Gate 2: Deploy manifest hygiene check (zero :latest container image tags).
    Write-Host "`n==> Gate 2: Verify deploy manifests contain zero ':latest' image tags"
    $manifestFiles = @()
    $composeDir = Join-Path $repoRoot 'deploy\compose'
    $k8sBaseDir = Join-Path $repoRoot 'deploy\kubernetes\base'
    if (Test-Path -LiteralPath $composeDir) {
        $manifestFiles += @(Get-ChildItem -Path $composeDir -File | Where-Object { $_.Name -eq 'Dockerfile' -or $_.Extension -in '.yml', '.yaml' })
    }
    if (Test-Path -LiteralPath $k8sBaseDir) {
        $manifestFiles += @(Get-ChildItem -Path $k8sBaseDir -Filter '*.yaml' -File)
    }

    foreach ($mf in $manifestFiles) {
        $content = Get-Content -LiteralPath $mf.FullName -Raw
        if ($content -match '(?im)(image:\s*[^\r\n#]*:latest(\s|$)|^\s*FROM\s+[^\r\n#]*:latest(\s|$)|newTag:\s*["'']?latest["'']?(\s|$))') {
            throw "Governance gate failed: forbidden ':latest' tag detected in '$($mf.FullName)'."
        }
    }
    Write-Host "    Checked $($manifestFiles.Count) deployment manifest(s): 0 ':latest' tags"

    # Gate 3: Locked NuGet restore (default ON unless -AllowUnlockedRestore specified).
    $useLockedMode = (-not $AllowUnlockedRestore) -or $LockedMode -or ($env:CI -eq 'true')
    $restoreArgs = @('restore', $solutionPath)
    if ($useLockedMode) {
        $restoreArgs += '--locked-mode'
    }

    Write-Host "`n==> Gate 3: dotnet $($restoreArgs -join ' ')"
    & $dotnet @restoreArgs
    if ($LASTEXITCODE -ne 0) {
        throw "dotnet restore failed with exit code $LASTEXITCODE."
    }

    # Gate 4: Deterministic build with TreatWarningsAsErrors.
    $buildArgs = @('build', $solutionPath, '-c', $Configuration, '--no-restore')
    Write-Host "`n==> Gate 4: dotnet $($buildArgs -join ' ')"
    & $dotnet @buildArgs
    if ($LASTEXITCODE -ne 0) {
        throw "dotnet build failed with exit code $LASTEXITCODE."
    }

    # Gate 5: Full test suite (Unit, Contract, Integration, Fault).
    # Use -m:1 so Docker-backed Integration and Fault test assemblies run sequentially without saturating Docker Desktop startup I/O.
    if (-not $SkipTests) {
        $testArgs = @('test', $solutionPath, '-c', $Configuration, '--no-build', '-m:1', '--verbosity', 'normal')
        Write-Host "`n==> Gate 5: dotnet $($testArgs -join ' ')"
        & $dotnet @testArgs
        if ($LASTEXITCODE -ne 0) {
            throw "dotnet test failed with exit code $LASTEXITCODE."
        }
    }

    # Gate 6: Crawler.Samples end-to-end vertical slice smoke test.
    if (-not $SkipSampleSmoke) {
        $sampleDll = Join-Path $repoRoot "samples\Crawler.Samples\bin\$Configuration\net11.0\Crawler.Samples.dll"
        if (-not (Test-Path -LiteralPath $sampleDll)) {
            throw "Crawler.Samples assembly not found at '$sampleDll'."
        }

        Write-Host "`n==> Gate 6: dotnet $sampleDll"
        & $dotnet $sampleDll
        if ($LASTEXITCODE -ne 0) {
            throw "Crawler.Samples smoke run failed with exit code $LASTEXITCODE."
        }
    }

    # Gate 7: Docker container cleanup verification.
    $dockerCmd = Get-Command docker -ErrorAction SilentlyContinue
    if ($null -ne $dockerCmd) {
        Write-Host "`n==> Gate 7: Verify zero leaked Docker test containers (label=crawler.v7.test)"
        $leaked = @(& $dockerCmd.Source ps -a --filter "label=crawler.v7.test" -q 2>$null | Where-Object { -not [string]::IsNullOrWhiteSpace($_) })
        if ($LASTEXITCODE -eq 0) {
            if ($leaked.Count -gt 0) {
                throw "Docker cleanup gate failed: found $($leaked.Count) leaked crawler.v7.test container(s): $($leaked -join ', ')"
            }
            Write-Host "    Docker cleanup verified (0 leaked containers)"
        }
        else {
            Write-Host "    Docker daemon unreachable; skipped container leak check."
        }
    }

    Write-Host "`nALL VERIFICATION GATES PASSED ($Configuration)."
}
finally {
    Pop-Location
}

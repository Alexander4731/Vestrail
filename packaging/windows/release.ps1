param(
    [Parameter(Mandatory = $true)][string]$Version,
    [Parameter(Mandatory = $true)][string]$WorkDirectory,
    [Parameter(Mandatory = $true)][string]$OutputDirectory,
    [switch]$SkipFrontend
)

$ErrorActionPreference = 'Stop'
if ($Version -notmatch '^v?\d+\.\d+\.\d+$') { throw 'Expected a release version such as 0.3.18.' }
New-Item -ItemType Directory -Path $WorkDirectory -Force | Out-Null
New-Item -ItemType Directory -Path $OutputDirectory -Force | Out-Null
$work = (Resolve-Path -LiteralPath $WorkDirectory).Path
$output = (Resolve-Path -LiteralPath $OutputDirectory).Path

$repo = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
if (-not $SkipFrontend) {
    if (-not (Get-Command npm.cmd -ErrorAction SilentlyContinue)) { throw 'Source builds require Node.js/npm; release users only need start.bat.' }
    $originalExport = $env:NEXT_EXPORT
    Push-Location (Join-Path $repo 'web')
    try {
        & npm.cmd ci
        if ($LASTEXITCODE -ne 0) { throw 'Installing frontend build dependencies failed.' }
        $env:NEXT_EXPORT = '1'
        & npm.cmd run build
        if ($LASTEXITCODE -ne 0) { throw 'Building the frontend failed.' }
    } finally {
        $env:NEXT_EXPORT = $originalExport
        Pop-Location
    }
    $embedded = Join-Path $repo 'server/webui/dist'
    New-Item -ItemType Directory -Path $embedded -Force | Out-Null
    $embedded = (Resolve-Path -LiteralPath $embedded).Path
    if (-not $embedded.StartsWith(([System.IO.Path]::GetFullPath($repo).TrimEnd('\', '/') + [System.IO.Path]::DirectorySeparatorChar), [System.StringComparison]::OrdinalIgnoreCase)) {
        throw 'The frontend mirror destination is outside the repository.'
    }
    & robocopy.exe (Join-Path $repo 'web/out') $embedded /MIR /R:0 /W:0 /NFL /NDL /NJH /NJS /NP
    if ($LASTEXITCODE -ge 8) { throw 'Copying the frontend export failed.' }
}

function Get-RuntimeArchive([string]$Name, [string]$Url, [string]$SHA256) {
    $archive = Join-Path $work "$Name.zip"
    Invoke-WebRequest -Uri $Url -OutFile $archive -MaximumRetryCount 2
    if ((Get-FileHash -LiteralPath $archive -Algorithm SHA256).Hash -ne $SHA256) {
        throw "SHA-256 verification failed for $Name."
    }
    return $archive
}

# PostgreSQL stays on major version 17 for existing portable data directories.
$postgresArchive = Get-RuntimeArchive 'postgresql-17.12' 'https://get.enterprisedb.com/postgresql/postgresql-17.12-1-windows-x64-binaries.zip' 'a2cd8a774389347b70be7748ac4a37ef43cb6ee539c5fc3e85ae264b15e4a04c'
$nodeArchive = Get-RuntimeArchive 'node-24.22.3' 'https://nodejs.org/dist/v24.22.3/node-v24.22.3-win-x64.zip' 'e612af99f626ab415ea225af6bce5c971feb448cb5cae250bb1c3fa50c5f7d9f'
$chromeArchive = Get-RuntimeArchive 'chrome-158.0.8127.88' 'https://storage.googleapis.com/chrome-for-testing-public/158.0.8127.88/win64/chrome-win64.zip' 'fda73ca9ffc7f02c5c85165cb472152540a76a7cecd8ec11314ea781e4454109'
$pythonArchive = Get-RuntimeArchive 'python-3.14.10' 'https://www.python.org/ftp/python/3.14.10/python-3.14.10-embed-amd64.zip' '90905e64a840557d8c1bc4f5b74db3d7ee85e3ffb217611cac1c7813acea4159'
$pgSource = Join-Path $work 'postgresql-source'
$nodeSource = Join-Path $work 'node-source'
Expand-Archive -LiteralPath $postgresArchive -DestinationPath $pgSource
Expand-Archive -LiteralPath $nodeArchive -DestinationPath $nodeSource

$buildInputs = @{
    Version = $Version
    PostgreSQLRoot = Join-Path $pgSource 'pgsql'
    NodeRoot = Join-Path $nodeSource 'node-v24.22.3-win-x64'
    PythonArchive = $pythonArchive
    ChromeArchive = $chromeArchive
    OutputDirectory = $output
}
& (Join-Path $PSScriptRoot 'build.ps1') @buildInputs

$package = Join-Path $output "vestrail-$($Version.TrimStart('v'))-windows-amd64"
# Package before smoke testing: no generated passwords, config or databases can
# enter the archive. The workflow tests a separate extraction of this exact zip.
foreach ($name in @('config.json', 'data', 'jwt.key')) {
    if (Test-Path -LiteralPath (Join-Path $package $name)) { throw "Unexpected runtime data in package: $name" }
}
Compress-Archive -LiteralPath $package -DestinationPath "$package.zip" -CompressionLevel Optimal
Write-Output "RELEASE_ARCHIVE=$package.zip"

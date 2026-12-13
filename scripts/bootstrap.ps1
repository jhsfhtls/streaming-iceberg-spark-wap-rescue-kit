$ErrorActionPreference = "Stop"

$RepoRoot = Resolve-Path (Join-Path $PSScriptRoot "..")
Set-Location $RepoRoot

if (-not (Test-Path ".venv\Scripts\python.exe")) {
    if (Get-Command uv -ErrorAction SilentlyContinue) {
        uv venv .venv --python 3.12
        uv pip install --python .\.venv\Scripts\python.exe -e ".[dev]"
    }
    else {
        python -m venv .venv
        .\.venv\Scripts\python.exe -m pip install --upgrade pip
        .\.venv\Scripts\python.exe -m pip install -e ".[dev]"
    }
}

$StateRoot = Join-Path $HOME ".sis-kit"
New-Item -ItemType Directory -Force -Path $StateRoot | Out-Null

.\.venv\Scripts\sis.exe eval --small-file-count 20 --skew-fact-rows 1000
if ($LASTEXITCODE -ne 0) {
    exit $LASTEXITCODE
}
Write-Host "Bootstrap complete. State root: $StateRoot"

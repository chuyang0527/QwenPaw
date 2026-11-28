# Node Hub agent launcher (Windows PowerShell)
#
# Copy node.env.example.ps1 to node.env.ps1 next to this file, fill in the
# token, then run:
#   powershell -ExecutionPolicy Bypass -File .\start-node.ps1
#
# Use the QwenPaw virtual environment's python so websockets/httpx are present.

param(
    [string]$Python = "",
    [switch]$AutoApprove
)

$ErrorActionPreference = "Stop"
$here = Split-Path -Parent $MyInvocation.MyCommand.Path
$envFile = Join-Path $here "node.env.ps1"
if (Test-Path $envFile) {
    . $envFile
}

if (-not $Python) {
    $Python = $env:QWENPAW_PYTHON
}
if (-not $Python) {
    # Fall back to the python on PATH.
    $Python = "python"
}

if ($AutoApprove) {
    $env:NODE_HUB_AUTO_APPROVE = "1"
}

Write-Host "Starting Node Hub agent -> $env:NODE_HUB_URL (node: $env:NODE_HUB_ID)" -ForegroundColor Cyan
& $Python (Join-Path $here "agent.py")
exit $LASTEXITCODE
param([switch]$Replay, [switch]$Recovery, [switch]$SinkOutage)

$ErrorActionPreference = 'Stop'
Push-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)
try {
    $options = @()
    if ($Replay) { $options += '--replay' }
    if ($Recovery) { $options += '--recovery' }
    if ($SinkOutage) { $options += '--sink-outage' }
    $launcher = Get-Command py -ErrorAction SilentlyContinue
    if ($launcher) {
        & $launcher.Source -3 integration-tests/smoke.py @options
    } else {
        python integration-tests/smoke.py @options
    }
    if ($LASTEXITCODE -ne 0) { throw 'PulseStream demo failed.' }
} finally {
    Pop-Location
}

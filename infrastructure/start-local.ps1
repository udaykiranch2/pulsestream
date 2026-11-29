param([switch]$Observability)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
Push-Location -LiteralPath $root
try {
    $engine = docker info --format '{{.OSType}}'
    if ($LASTEXITCODE -ne 0 -or $engine -ne 'linux') {
        throw 'Start Docker Desktop with Linux containers, then run this script again.'
    }
    docker compose version
    if ($LASTEXITCODE -ne 0) { throw 'Docker Compose v2 is required.' }

    $local = Join-Path $root '.local'
    $envFile = Join-Path $root '.env'
    if (!(Test-Path -LiteralPath $envFile)) {
        $legacyEnvFile = Join-Path $local 'compose.env'
        if (Test-Path -LiteralPath $legacyEnvFile) {
            Copy-Item -LiteralPath $legacyEnvFile -Destination $envFile
        } else {
            [void][IO.Directory]::CreateDirectory($local)
            $names = @('PULSE_CLICKHOUSE_PASSWORD', 'PULSE_S3_SECRET_KEY', 'PULSE_GRAFANA_PASSWORD')
            $lines = foreach ($name in $names) {
                "$name=$([Guid]::NewGuid().ToString('N'))"
            }
            $tempFile = Join-Path $local 'compose.env.tmp'
            [IO.File]::WriteAllLines($tempFile, [string[]]$lines)
            Move-Item -LiteralPath $tempFile -Destination $envFile
        }
    }

    $options = @('--env-file', $envFile)
    if ($Observability) { $options += @('--profile', 'observability') }
    docker compose @options build ingestion flink-jobmanager
    if ($LASTEXITCODE -ne 0) { throw 'PulseStream image build failed.' }
    docker compose @options up --no-build --detach --wait --wait-timeout 420
    if ($LASTEXITCODE -ne 0) { throw 'PulseStream startup failed. Use docker compose with the same env file to inspect logs.' }
    Write-Output 'Dashboard  http://localhost:8092'
    Write-Output 'Ingestion  http://localhost:8091/events'
    Write-Output 'Flink      http://localhost:8087'
} finally {
    Pop-Location
}

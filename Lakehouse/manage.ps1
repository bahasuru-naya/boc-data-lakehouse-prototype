<#
.SYNOPSIS
  BOC Data Lakehouse - Management Utility for Windows (PowerShell)
.DESCRIPTION
  Commands:
    .\manage.ps1 up          Start the complete Lakehouse stack in detached mode
    .\manage.ps1 down        Stop all Lakehouse containers
    .\manage.ps1 status      Show status of containers and live resource consumption
    .\manage.ps1 logs [svc]  Tail logs of all or a specific service
    .\manage.ps1 reset       Tear down containers and clear all Lakehouse data
    .\manage.ps1 seed        Provision Superset Gold datasets and dashboard metadata
#>

param(
    [Parameter(Position=0)]
    [ValidateSet("up", "down", "status", "logs", "reset", "seed", "help")]
    [string]$Command = "help",

    [Parameter(Position=1)]
    [string]$Service = ""
)

$LakehouseDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$ComposeFiles = @(
    "-f", "docker-compose.yml",
    "-f", "docker-compose-governance.yml",
    "-f", "docker-compose-governance.override.yml"
)

function Ensure-Volumes {
    $volumes = @("landing", "postgres", "minio")
    foreach ($vol in $volumes) {
        $path = Join-Path $LakehouseDir "volumes\$vol"
        if (-not (Test-Path $path)) {
            New-Item -ItemType Directory -Path $path -Force | Out-Null
        }
    }
}

switch ($Command) {
    "up" {
        Write-Host "Ensuring volume storage directories exist..." -ForegroundColor Cyan
        Ensure-Volumes

        Write-Host "Starting the complete BOC Lakehouse stack..." -ForegroundColor Green
        Set-Location $LakehouseDir
        docker compose @ComposeFiles --profile hooks up -d --build
        if ($LASTEXITCODE -ne 0) {
            throw "Lakehouse startup failed with exit code $LASTEXITCODE"
        }

        Write-Host "`nWaiting for services to initialize..." -ForegroundColor Yellow
        Start-Sleep -Seconds 5
        docker compose @ComposeFiles --profile hooks ps

        Write-Host "`n========================================================" -ForegroundColor Cyan
        Write-Host "  BOC DATA LAKEHOUSE FULL STACK STARTED" -ForegroundColor Cyan
        Write-Host "========================================================" -ForegroundColor Cyan
        Write-Host "  BOC Simulator UI:   http://localhost:8090" -ForegroundColor White
        Write-Host "  MinIO S3 Console:   http://localhost:9001 (credentials in .env)" -ForegroundColor White
        Write-Host "  Spark Master UI:    http://localhost:8080" -ForegroundColor White
        Write-Host "  Spark Worker UI:    http://localhost:8081" -ForegroundColor White
        Write-Host "  Trino SQL:          https://localhost:8085 (Keycloak OAuth; dev certificate)" -ForegroundColor White
        Write-Host "  Apache Superset:    http://localhost:8088" -ForegroundColor White
        Write-Host "  Keycloak:           http://localhost:8082" -ForegroundColor White
        Write-Host "  Ranger:             http://localhost:6080" -ForegroundColor White
        Write-Host "  Atlas:              http://localhost:21000" -ForegroundColor White
        Write-Host "  Kafka UI:           http://localhost:8089" -ForegroundColor White
        Write-Host "========================================================`n" -ForegroundColor Cyan
    }

    "down" {
        Write-Host "Stopping BOC Lakehouse Stack..." -ForegroundColor Yellow
        Set-Location $LakehouseDir
        docker compose @ComposeFiles --profile hooks down
        Write-Host "Lakehouse services stopped." -ForegroundColor Green
    }

    "status" {
        Set-Location $LakehouseDir
        Write-Host "`n--- Docker Compose Services ---" -ForegroundColor Cyan
        docker compose @ComposeFiles --profile hooks ps
        Write-Host "`n--- Live Container Resource Usage (RAM & CPU) ---" -ForegroundColor Cyan
        docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}\t{{.NetIO}}"
    }

    "logs" {
        Set-Location $LakehouseDir
        if ($Service) {
            docker compose @ComposeFiles --profile hooks logs -f --tail=50 $Service
        } else {
            docker compose @ComposeFiles --profile hooks logs -f --tail=30
        }
    }

    "reset" {
        $confirm = Read-Host "Are you sure you want to stop and delete all volume data? (y/N)"
        if ($confirm -eq "y" -or $confirm -eq "Y") {
            Set-Location $LakehouseDir
            docker compose @ComposeFiles --profile hooks down -v
            if ($LASTEXITCODE -ne 0) {
                throw "Lakehouse shutdown failed with exit code $LASTEXITCODE"
            }
            $volDir = Join-Path $LakehouseDir "volumes"
            if (Test-Path $volDir) {
                Remove-Item -Recurse -Force $volDir -ErrorAction SilentlyContinue
            }
            Ensure-Volumes
            Write-Host "Reset complete. Volumes cleared." -ForegroundColor Green
        } else {
            Write-Host "Reset cancelled." -ForegroundColor Yellow
        }
    }

    "seed" {
        Write-Host "Provisioning Superset Gold datasets and dashboard metadata..." -ForegroundColor Cyan
        Set-Location $LakehouseDir
        docker compose @ComposeFiles --profile hooks exec -T superset python /app/superset/init/rebuild_dashboard.py
        if ($LASTEXITCODE -ne 0) {
            throw "Superset dashboard provisioning failed with exit code $LASTEXITCODE"
        }
        Write-Host "Dashboard provisioning completed." -ForegroundColor Green
    }

    default {
        Write-Host "Usage: .\manage.ps1 [up | down | status | logs | reset | seed]" -ForegroundColor Yellow
        Write-Host "  up       - Launch all core, governance, and lineage-hook services"
        Write-Host "  down     - Stop all Lakehouse services"
        Write-Host "  status   - View running containers and real-time RAM/CPU"
        Write-Host "  logs     - Follow container logs (optionally pass service name)"
        Write-Host "  reset    - Stop all services and wipe persistent data (confirmation required)"
        Write-Host "  seed     - Provision Superset Gold datasets and the dashboard"
    }
}

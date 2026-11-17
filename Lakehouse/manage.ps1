<#
.SYNOPSIS
  BOC Data Lakehouse - Management Utility for Windows (PowerShell)
.DESCRIPTION
  Commands:
    .\manage.ps1 up          Start all containers in detached mode
    .\manage.ps1 down        Stop all containers
    .\manage.ps1 status      Show status of containers and live resource consumption
    .\manage.ps1 logs [svc]  Tail logs of all or a specific service (e.g. .\manage.ps1 logs spark-jobs)
    .\manage.ps1 reset       Tear down containers and clear volume storage
    .\manage.ps1 seed        Trigger Superset database connection imports
#>

param(
    [Parameter(Position=0)]
    [ValidateSet("up", "down", "status", "logs", "reset", "seed", "help")]
    [string]$Command = "help",

    [Parameter(Position=1)]
    [string]$Service = ""
)

$LakehouseDir = Split-Path -Parent $MyInvocation.MyCommand.Path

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

        Write-Host "Starting BOC Lakehouse Stack via Docker Compose..." -ForegroundColor Green
        Set-Location $LakehouseDir
        docker compose up -d

        Write-Host "`nWaiting for core services to initialize..." -ForegroundColor Yellow
        Start-Sleep -Seconds 5
        docker compose ps

        Write-Host "`n========================================================" -ForegroundColor Cyan
        Write-Host "  BOC DATA LAKEHOUSE SERVICES READY" -ForegroundColor Cyan
        Write-Host "========================================================" -ForegroundColor Cyan
        Write-Host "  BOC Simulator UI:   http://localhost:8090" -ForegroundColor White
        Write-Host "  MinIO S3 Console:   http://localhost:9001 (minioadmin / MinioLake2026!)" -ForegroundColor White
        Write-Host "  Spark Master UI:    http://localhost:8080" -ForegroundColor White
        Write-Host "  Spark Worker UI:    http://localhost:8081" -ForegroundColor White
        Write-Host "  Trino Web UI:       http://localhost:8085" -ForegroundColor White
        Write-Host "  Apache Superset:    http://localhost:8088 (admin / admin)" -ForegroundColor White
        Write-Host "========================================================`n" -ForegroundColor Cyan
    }

    "down" {
        Write-Host "Stopping BOC Lakehouse Stack..." -ForegroundColor Yellow
        Set-Location $LakehouseDir
        docker compose down
        Write-Host "All services stopped." -ForegroundColor Green
    }

    "status" {
        Set-Location $LakehouseDir
        Write-Host "`n--- Docker Compose Services ---" -ForegroundColor Cyan
        docker compose ps
        Write-Host "`n--- Live Container Resource Usage (RAM & CPU) ---" -ForegroundColor Cyan
        docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}\t{{.NetIO}}"
    }

    "logs" {
        Set-Location $LakehouseDir
        if ($Service) {
            docker compose logs -f --tail=50 $Service
        } else {
            docker compose logs -f --tail=30
        }
    }

    "reset" {
        $confirm = Read-Host "Are you sure you want to stop and delete all volume data? (y/N)"
        if ($confirm -eq "y" -or $confirm -eq "Y") {
            Set-Location $LakehouseDir
            docker compose down -v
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
        Write-Host "Triggering Superset Datasources & Catalog Seed..." -ForegroundColor Cyan
        docker exec -it superset superset import-datasources -p /app/pythonpath/datasources.yaml 2>$null
        Write-Host "Seeding triggered." -ForegroundColor Green
    }

    default {
        Write-Host "Usage: .\manage.ps1 [up | down | status | logs | reset | seed]" -ForegroundColor Yellow
        Write-Host "  up       - Launch the entire Lakehouse stack"
        Write-Host "  down     - Stop all containers"
        Write-Host "  status   - View running containers and real-time RAM/CPU"
        Write-Host "  logs     - Follow container logs (optionally pass service name)"
        Write-Host "  reset    - Clean teardown and volume wipe"
        Write-Host "  seed     - Import preconfigured database connections into Superset"
    }
}

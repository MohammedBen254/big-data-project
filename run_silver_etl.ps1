<#
.SYNOPSIS
    Syncs PySpark ETL scripts to hadoop-master and executes Bronze -> Silver formatting jobs.

.EXAMPLE
    .\run_silver_etl.ps1
    .\run_silver_etl.ps1 -Datasets weather,agriculture
    .\run_silver_etl.ps1 -SparkMaster "local[*]"
#>

param(
    [string[]]$Datasets = @("weather", "agriculture", "maritime"),
    [string]$MasterContainer = "hadoop-master",
    [string]$SparkMaster = "yarn",
    [string]$DriverMemory = "2g",
    [string]$ExecutorMemory = "2g"
)

$ErrorActionPreference = "Stop"

Write-Host "=== 1. Syncing spark_jobs/ to $MasterContainer ===" -ForegroundColor Cyan
$localSparkDir = Join-Path $PSScriptRoot "spark_jobs"
docker exec $MasterContainer bash -lc "mkdir -p /root/natural_resources_jobs"
docker cp "$localSparkDir/." "${MasterContainer}:/root/natural_resources_jobs/"
if ($LASTEXITCODE -ne 0) {
    throw "Failed to copy spark_jobs/ to $MasterContainer. Is Docker running and the cluster started?"
}

$jobMap = @{
    "weather"     = "silver_weather_hydrique.py"
    "agriculture" = "silver_agriculture.py"
    "maritime"    = "silver_maritime.py"
}

foreach ($ds in $Datasets) {
    if (-not $jobMap.ContainsKey($ds)) {
        Write-Warning "Unknown dataset '$ds' (valid: weather, agriculture, maritime). Skipping."
        continue
    }

    $script = $jobMap[$ds]
    Write-Host "`n=== Running PySpark Silver ETL: $ds ($script) ===" -ForegroundColor Yellow

    $cmd = @(
        "export PATH=/usr/local/hadoop/bin:/usr/local/spark/bin:`$PATH;",
        "export PYSPARK_PYTHON=python3;",
        "cd /root/natural_resources_jobs &&",
        "spark-submit",
        "--master $SparkMaster",
        "--driver-memory $DriverMemory",
        "--executor-memory $ExecutorMemory",
        "--py-files /root/natural_resources_jobs/common.py",
        "/root/natural_resources_jobs/$script"
    ) -join " "

    docker exec $MasterContainer bash -lc $cmd
    if ($LASTEXITCODE -ne 0) {
        throw "Spark job failed for $ds ($script)."
    }
}

Write-Host "`n=== Verifying HDFS Silver Parquet Outputs ===" -ForegroundColor Cyan
docker exec $MasterContainer bash -lc "export PATH=/usr/local/hadoop/bin:`$PATH; hdfs dfs -du -h /user/root/natural_resources/silver"

Write-Host "`nSilver ETL complete!" -ForegroundColor Green

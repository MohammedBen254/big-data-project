<#
.SYNOPSIS
    Starts the elmendili Hadoop/Spark cluster and uploads staged Bronze data into HDFS.

.DESCRIPTION
    1. Starts hadoop-master, hadoop-slave1, hadoop-slave2 containers (if stopped).
    2. Starts HDFS and YARN inside hadoop-master (idempotent).
    3. Creates /user/root/natural_resources/{bronze,silver,gold} directories in HDFS.
    4. Uploads staged files from D:\Big Data Datasets\staging into HDFS Bronze one file
       at a time (cleaning up the container staging file after each upload to save disk space).
    5. Copies spark_jobs/ into /root/natural_resources_jobs inside hadoop-master.

.EXAMPLE
    .\load_to_hdfs.ps1
    .\load_to_hdfs.ps1 -Datasets weather,agriculture
    .\load_to_hdfs.ps1 -StagingRoot "D:\Big Data Datasets\staging"
#>

param(
    [string]$StagingRoot = "D:\Big Data Datasets\staging",
    [string[]]$Datasets = @("weather", "agriculture", "maritime"),
    [string]$MasterContainer = "hadoop-master",
    [string[]]$SlaveContainers = @("hadoop-slave1", "hadoop-slave2"),
    [string]$HdfsBase = "/user/root/natural_resources"
)

$ErrorActionPreference = "Stop"

function Invoke-MasterBash {
    param([string]$Cmd)
    # Source profile so HADOOP_HOME, SPARK_HOME, JAVA_HOME, PATH are always loaded
    $wrapped = "export PATH=/usr/local/hadoop/bin:/usr/local/hadoop/sbin:/usr/local/spark/bin:`$PATH; $Cmd"
    docker exec $MasterContainer bash -lc $wrapped
    if ($LASTEXITCODE -ne 0) {
        throw "Command failed on ${MasterContainer}: $Cmd"
    }
}

Write-Host "=== 1. Checking Docker Engine & Starting Cluster Containers ===" -ForegroundColor Cyan
docker info *> $null
if ($LASTEXITCODE -ne 0) {
    throw "Docker is not running. Please start Docker Desktop first and re-run this script."
}

$allContainers = @($MasterContainer) + $SlaveContainers
foreach ($c in $allContainers) {
    $running = docker inspect -f "{{.State.Running}}" $c 2>$null
    if ($LASTEXITCODE -ne 0) {
        throw "Container '$c' not found. Verify your elmendili cluster containers exist (docker ps -a)."
    }
    if ($running -ne "true") {
        Write-Host "  Starting container: $c"
        docker start $c | Out-Null
    } else {
        Write-Host "  Already running   : $c"
    }
}

Write-Host "`n=== 2. Starting SSH, HDFS, and YARN on $MasterContainer ===" -ForegroundColor Cyan
foreach ($c in $allContainers) {
    docker exec $c bash -lc "service ssh status >/dev/null 2>&1 || service ssh start" | Out-Null
}

Invoke-MasterBash @"
jps | grep -q NameNode || start-dfs.sh
jps | grep -q ResourceManager || start-yarn.sh
hdfs dfsadmin -safemode wait
"@

Write-Host "`n=== 3. Creating HDFS Medallion Directories under $HdfsBase ===" -ForegroundColor Cyan
Invoke-MasterBash @"
hdfs dfs -mkdir -p $HdfsBase/bronze/weather_noaa_gsod
hdfs dfs -mkdir -p $HdfsBase/bronze/agriculture_faostat
hdfs dfs -mkdir -p $HdfsBase/bronze/maritime_ais
hdfs dfs -mkdir -p $HdfsBase/silver
hdfs dfs -mkdir -p $HdfsBase/gold
mkdir -p /tmp/nr_upload
"@

function Upload-FolderToHdfs {
    param(
        [string]$LocalDir,
        [string]$HdfsDir,
        [string]$Filter = "*"
    )

    if (-not (Test-Path $LocalDir)) {
        Write-Warning "Local staging folder not found, skipping: $LocalDir"
        return
    }

    $files = Get-ChildItem -Path $LocalDir -File -Filter $Filter | Where-Object {
        -not $_.Name.StartsWith(".") -and -not $_.Name.EndsWith(".part")
    }

    if ($files.Count -eq 0) {
        Write-Warning "No staged files found in $LocalDir (run 'python prepare_staging.py' first)."
        return
    }

    foreach ($file in $files) {
        $sizeMB = [math]::Round($file.Length / 1MB, 2)
        Write-Host "  Uploading $($file.Name) ($sizeMB MB) -> $HdfsDir/" -ForegroundColor Yellow

        $containerTmp = "/tmp/nr_upload/$($file.Name)"
        docker cp $file.FullName "${MasterContainer}:${containerTmp}"
        if ($LASTEXITCODE -ne 0) {
            throw "docker cp failed for $($file.FullName)"
        }

        Invoke-MasterBash "hdfs dfs -put -f '$containerTmp' '$HdfsDir/' && rm -f '$containerTmp'"
    }
}

Write-Host "`n=== 4. Uploading Staged Bronze Datasets to HDFS ===" -ForegroundColor Cyan
if ($Datasets -contains "weather") {
    Upload-FolderToHdfs -LocalDir (Join-Path $StagingRoot "weather_noaa_gsod") `
                        -HdfsDir "$HdfsBase/bronze/weather_noaa_gsod" `
                        -Filter "*.csv.gz"
}

if ($Datasets -contains "agriculture") {
    Upload-FolderToHdfs -LocalDir (Join-Path $StagingRoot "agriculture_faostat") `
                        -HdfsDir "$HdfsBase/bronze/agriculture_faostat" `
                        -Filter "*"
}

if ($Datasets -contains "maritime") {
    Upload-FolderToHdfs -LocalDir (Join-Path $StagingRoot "maritime_ais") `
                        -HdfsDir "$HdfsBase/bronze/maritime_ais" `
                        -Filter "*.csv.gz"
}

Write-Host "`n=== 5. Syncing PySpark ETL Jobs to $MasterContainer ===" -ForegroundColor Cyan
$localSparkDir = Join-Path $PSScriptRoot "spark_jobs"
if (Test-Path $localSparkDir) {
    Invoke-MasterBash "mkdir -p /root/natural_resources_jobs"
    docker cp "$localSparkDir/." "${MasterContainer}:/root/natural_resources_jobs/"
    Write-Host "  Synced spark_jobs/ -> ${MasterContainer}:/root/natural_resources_jobs/"
}

Write-Host "`n=== 6. Verifying HDFS Bronze Contents ===" -ForegroundColor Cyan
Invoke-MasterBash "hdfs dfs -du -h $HdfsBase/bronze"
Invoke-MasterBash "hdfs dfs -ls -R $HdfsBase/bronze"

Write-Host "`nBronze load complete! Next step: .\run_silver_etl.ps1" -ForegroundColor Green

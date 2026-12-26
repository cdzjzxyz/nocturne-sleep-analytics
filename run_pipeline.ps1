# run_pipeline.ps1
# Sleep Health Big Data Platform - Spark Consolidated Pipeline Runner

Write-Host "============================================================" -ForegroundColor Cyan
Write-Host "         Sleep Health Big Data Platform - Pipeline Runner" -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan

# 0. Ensure required Python packages exist inside spark-master (reproducible on fresh containers)
Write-Host "[INFO] Checking Spark Python dependencies (pandas<3, pyspark2pmml)..." -ForegroundColor Yellow
docker exec -u root spark-master python3 -c "import pandas, pyspark2pmml" 2>$null
if ($LASTEXITCODE -ne 0) {
    Write-Host "[INFO] Installing missing Python dependencies in spark-master..." -ForegroundColor Yellow
    docker exec -u root spark-master pip install -q --root-user-action=ignore "pandas<3" pyspark2pmml
}

# 1. Submit Spark Job
Write-Host "[INFO] Submitting consolidated Spark pipeline job..." -ForegroundColor Yellow

# Pass -u root to avoid UnixLoginModule NPE (NullPointerException: invalid null input: name)
docker exec -u root -i spark-master /opt/bitnami/spark/bin/spark-submit --master spark://spark-master:7077 --jars /opt/spark-apps/mysql-connector-j-8.0.33.jar --packages org.jpmml:pmml-sparkml:3.1.12 --conf spark.jars.ivy=/tmp/.ivy2 --conf spark.sql.warehouse.dir=hdfs://namenode:9000/user/hive/warehouse /opt/spark-apps/run_pipeline.py

if ($LASTEXITCODE -eq 0) {
    Write-Host "`n[OK] Spark consolidated pipeline job completed successfully!" -ForegroundColor Green
    
    # 2. Sync PMML Model to Spring Boot Backend
    $pmml_src = "spark-apps\sleep_score_rf.pmml"
    $pmml_dst = "sleep-dashboard-backend\src\main\resources\models\sleep_score_rf.pmml"
    
    Write-Host "[INFO] Syncing PMML prediction model to Spring Boot backend..." -ForegroundColor Yellow
    if (Test-Path $pmml_src) {
        $dst_dir = [System.IO.Path]::GetDirectoryName($pmml_dst)
        if (-not (Test-Path $dst_dir)) {
            New-Item -ItemType Directory -Force -Path $dst_dir | Out-Null
        }
        Copy-Item -Path $pmml_src -Destination $pmml_dst -Force
        Write-Host "[OK] Model successfully synced to: $pmml_dst" -ForegroundColor Green
    } else {
        Write-Host "[WARN] PMML model not found at $pmml_src, skipping sync." -ForegroundColor Yellow
    }
} else {
    Write-Host "`n[ERROR] Spark pipeline job failed. Please check the logs above." -ForegroundColor Red
}

Write-Host "`n============================================================" -ForegroundColor Cyan
Write-Host "                         Task Finished" -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan



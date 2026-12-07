$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")

function Run-Step($name, [scriptblock]$block) {
    Write-Host "== $name ==" -ForegroundColor Cyan
    & $block
    if ($LASTEXITCODE -ne 0) { throw "Step failed: $name" }
}

Run-Step "Java: ingestion-pipelines" { mvn -B -f ingestion-pipelines/pom.xml test }

Run-Step "Java: api-services" { mvn -B -f api-services/pom.xml test }

Run-Step "Airflow DAG tests (Docker)" {
    docker run --rm -v "$((Get-Location).Path):/app" -w /app python:3.11 `
        bash -c "pip install -q -r orchestration/requirements.txt && pytest orchestration/tests/ -v"
}

Run-Step "Terraform format" { terraform fmt -check -recursive infrastructure }

Run-Step "Terraform validate" {
    terraform -chdir=infrastructure/environments/dev init -backend=false -input=false
    if ($LASTEXITCODE -ne 0) { throw "terraform init failed" }
    terraform -chdir=infrastructure/environments/dev validate
}

Write-Host "All checks passed." -ForegroundColor Green
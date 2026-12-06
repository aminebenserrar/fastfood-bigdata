param([Parameter(Mandatory=$true)][ValidateSet('2','3','4','5','6')][string]$Part)
$ErrorActionPreference = 'Continue'
Set-Location (Split-Path $PSScriptRoot -Parent)
$files = @{'2'='02_rdd.py';'3'='03_sql.py';'4'='04_graph.py';'5'='05_streaming.py';'6'='06_pipeline.py'}
New-Item -ItemType Directory -Force runtime | Out-Null
docker compose exec -T jupyter /opt/jupyter/bin/python -u "/opt/project/scripts/$($files[$Part])" 2>&1 | Tee-Object -FilePath "runtime/partie$Part.log"
if ($LASTEXITCODE -ne 0) { throw "Echec de la partie $Part, consulter runtime/partie$Part.log" }

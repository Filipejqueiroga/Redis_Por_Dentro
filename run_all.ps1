# Executa todas as demonstrações (D1–D6) do zero (Windows/PowerShell).
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

Write-Host ">> derrubando ambiente anterior (inclusive volumes)"
docker compose --profile runner down -v --remove-orphans

Write-Host ">> subindo os servidores Redis"
docker compose up -d --wait redis redis-rdb

Write-Host ">> executando D1-D6"
docker compose run --rm --build runner python scripts/run_all.py

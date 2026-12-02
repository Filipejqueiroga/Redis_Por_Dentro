#!/usr/bin/env bash
# Executa todas as demonstrações (D1–D6) do zero.
set -euo pipefail
cd "$(dirname "$0")"

echo ">> derrubando ambiente anterior (inclusive volumes)"
docker compose --profile runner down -v --remove-orphans

echo ">> subindo os servidores Redis"
docker compose up -d --wait redis redis-rdb

echo ">> executando D1–D6"
docker compose run --rm --build runner python scripts/run_all.py

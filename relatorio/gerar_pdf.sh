#!/usr/bin/env bash
# Gera relatorio/relatorio.pdf a partir de relatorio.md (pandoc + LaTeX em contêiner).
set -euo pipefail
cd "$(dirname "$0")/.."
MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W 2>/dev/null || pwd)":/data -w /data/relatorio \
  pandoc/extra:3.6 relatorio.md -o relatorio.pdf \
  --pdf-engine=lualatex -V mainfont="Latin Modern Roman" -V colorlinks=true
echo "relatorio/relatorio.pdf gerado"

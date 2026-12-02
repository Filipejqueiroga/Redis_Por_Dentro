# Redis por dentro — Exercício 12 (GDCOC0098 · Big Data)

| | |
|---|---|
| **Aluno** | Filipe Juscelino Queiroga Lacerda |
| **Matrícula** | 20240008682 |
| **Disciplina** | GDCOC0098 · Big Data — Centro de Informática, UFPB |
| **Engine sorteado** | Redis 8.2 |

Exercício "Seu data engine por dentro".

O repositório mostra, com saídas reais, como os conceitos da aula aparecem dentro do Redis. Os exemplos usam a leitura da estação **A320 (João Pessoa), 12/11/2026 10h, temp = 27.9**.

| # | Demonstração | Script | Saída |
|---|---|---|---|
| D1 | Estrutura física: o listpack byte a byte, na memória, no RDB e no AOF | `scripts/d1_estrutura.py` | `outputs/d1_estrutura.txt` |
| D2 | Durabilidade: AOF crescendo, `kill -9`, recuperação, AOF truncado e contraste com RDB | `scripts/d2_durabilidade.py` | `outputs/d2_durabilidade.txt` |
| D3 | Concorrência: sessões A/B, MULTI/EXEC, WATCH, lost update e atendente único | `scripts/d3_concorrencia.py` | `outputs/d3_concorrencia.txt` |
| D4 | Limpeza: sobrescrita, expiração ativa e preguiçosa, eviction LRU, UNLINK e reescrita do AOF | `scripts/d4_limpeza.py` | `outputs/d4_limpeza.txt` |
| D5 | RUM: amplificação de memória, de escrita (`everysec` vs `always`) e de leitura | `scripts/d5_rum.py` | `outputs/d5_rum.txt`, `outputs/rum_redis.png` |
| D6 | Extensão: séries temporais (chunks, regras e labels), mais um bônus com o Query Engine | `scripts/d6_extensao.py` | `outputs/d6_extensao.txt` |

## Entregáveis (seção 12 da aula)

| Pedido no enunciado | Onde está |
|---|---|
| 1. Repositório reproduzível: `docker-compose.yml` + scripts que executam D1–D6 do zero | [`docker-compose.yml`](docker-compose.yml), [`run_all.sh`](run_all.sh) / [`run_all.ps1`](run_all.ps1), [`scripts/`](scripts/) |
| 2. Saídas reais de cada demonstração | [`outputs/d1_estrutura.txt`](outputs/d1_estrutura.txt) … [`outputs/d6_extensao.txt`](outputs/d6_extensao.txt), mais [`outputs/ambiente.txt`](outputs/ambiente.txt) e as métricas em `outputs/*.json` |
| 3. Relatório curto (4–6 páginas) ligando cada evidência ao conceito da aula | [`relatorio/relatorio.pdf`](relatorio/relatorio.pdf) (5 páginas) · versão Markdown: [`relatorio/relatorio.md`](relatorio/relatorio.md) |

## Como executar

O único requisito é o **Docker** (com Compose v2).

```bash
./run_all.sh          # Linux, macOS ou Git Bash
```
```powershell
.\run_all.ps1         # Windows PowerShell
```

O script:
1. derruba qualquer execução anterior, **inclusive os volumes**, para começar do zero;
2. sobe `redis` (AOF, `appendfsync everysec`) e `redis-rdb` (só RDB, contraste do D2);
3. constrói o contêiner `runner` (Python 3.12 + redis-py + docker SDK) e executa D1–D6;
4. grava as saídas em `outputs/`: um `.txt` por demonstração, os `.json` com as métricas usadas no relatório, `ambiente.txt` e a figura do D5.

A execução completa leva cerca de 1 minuto. Para rodar uma demonstração isolada, com os servidores no ar:

```bash
docker compose up -d --wait redis redis-rdb
docker compose run --rm runner python scripts/d3_concorrencia.py
```

Para regerar o PDF do relatório (pandoc + LaTeX em contêiner):

```bash
./relatorio/gerar_pdf.sh
```

## Como funciona

```
docker-compose.yml   redis (AOF) · redis-rdb (RDB) · runner
redis/redis.conf     configuração do laboratório (AOF, sem rewrite automático, DEBUG liberado)
runner/              imagem Python das demonstrações
scripts/
  common.py          sessões que imitam o redis-cli, controle dos contêineres, leitura do AOF/RDB
  bytes_redis.py     decodificador do DUMP/RDB, LZF e listpack
  dados.py           leituras horárias da A320 (CSV do INMET, se houver em data/, ou série sintética)
  d1_ … d6_*.py      uma demonstração por arquivo
  run_all.py         executa tudo e registra o ambiente
outputs/             saídas reais da última execução (versionadas)
relatorio/           relatório em Markdown e PDF
```

O `runner` acessa o socket do Docker por três motivos:

- **D2:** derrubar o servidor com `SIGKILL` (o `kill -9` pedido no enunciado) e corromper o AOF com o servidor parado.
- **D5:** ler `/proc/1/io` do `redis-server` dentro do contêiner, para medir os bytes gravados.
- **Geral:** ler os logs de inicialização.

Os arquivos de persistência (`/data`) são montados no runner **somente para leitura**.

## Dados

O portal do INMET não permite download automatizado. Por isso, por padrão, `scripts/dados.py` gera um ano (2026) de leituras horárias sintéticas e determinísticas com o perfil da A320. Para usar dados oficiais, baixe em <https://portal.inmet.gov.br/dadoshistoricos> o CSV da estação (por exemplo `INMET_NE_PB_A320_JOAO PESSOA_01-01-2026_A_31-12-2026.CSV`) e coloque-o em `data/`. Em ambos os casos a leitura da aula (27.9) é preservada.

## Observações

- O Redis não tem senha, então a porta 6379 é publicada **só no loopback** (`127.0.0.1`). Ele fica fora do alcance da rede, e o runner fala com os servidores pela rede interna do Compose. O `redis-rdb` não publica porta nenhuma.
- `enable-debug-command yes` e `protected-mode no` são escolhas **de laboratório**, para usar `DEBUG RELOAD`, `DEBUG SET-ACTIVE-EXPIRE` e acesso entre contêineres. Não use essa configuração em produção.
- Tempos, latências e as porcentagens da eviction variam entre execuções. Os tamanhos em bytes (listpack, AOF por comando, RDB) são determinísticos.

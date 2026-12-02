---
title: "Redis por dentro: estrutura, durabilidade, concorrência, limpeza, RUM e séries temporais"
subtitle: "GDCOC0098 · Big Data — Exercício 12: seu data engine por dentro"
author: "Filipe Juscelino Queiroga Lacerda"
date: "Dezembro de 2026"
lang: pt-BR
geometry: margin=2.2cm
fontsize: 10pt
---

**Aluno:** Filipe Juscelino Queiroga Lacerda · **Matrícula:** 20240008682  
**Disciplina:** GDCOC0098 · Big Data (Centro de Informática, UFPB) · **Engine:** Redis 8.2.11  
**Repositório:** <https://github.com/Filipejqueiroga/Redis_Por_Dentro>  
**Como reproduzir:** `./run_all.sh` (ou `run_all.ps1`) · saídas completas em `outputs/d1_estrutura.txt` a `outputs/d6_extensao.txt`

# Introdução

O engine sorteado foi o **Redis**, que a aula descreve como "um quadro branco na memória com um único atendente que executa um pedido de cada vez". Este relatório verifica essa imagem com evidências reais. Todas as saídas citadas estão em `outputs/` e são geradas do zero por `./run_all.sh` (ou `run_all.ps1`). O ambiente usado foi Redis 8.2.11 (jemalloc 5.3.0, com os módulos Time Series, Search, JSON e Bloom), Docker 29.4 sobre WSL2 e um runner Python 3.12. O roteiro usa dois servidores: um com **AOF** (`appendfsync everysec`), que é o principal, e outro só com **RDB**, que serve de contraste no D2.

Os dados são leituras horárias da estação A320 (João Pessoa) ao longo de 2026, ou seja, 8.760 leituras. O portal do INMET recusou o download automatizado, então o repositório gera uma série sintética determinística com o perfil climático da estação. Se o CSV oficial for colocado em `data/`, ele é usado no lugar. Nos dois casos a leitura da aula é preservada: **A320, 12/11/2026 10h, temp = 27.9**. Cada leitura vira um HASH com a chave `inmet:A320:2026-11-12T10`.

# D1 — Estrutura física: onde mora o 27.9

*Saída: `outputs/d1_estrutura.txt`. Conceitos: seção 04 (dict global, `redisObject`, codificações adaptativas).*

A chave é uma entrada no **dicionário global** do keyspace. O valor é um `redisObject` cujo `encoding` é **listpack** (`OBJECT ENCODING`), com 104 B no total (`MEMORY USAGE`). Para enxergar os bytes, usamos `DUMP`, que devolve exatamente a serialização RDB do objeto, e decodificamos o resultado no script (`bytes_redis.py`):

```
byte 0 = 16 -> RDB_TYPE_HASH_LISTPACK      listpack: 38 00 00 00 = 56 B | 06 00 = 6 elementos
off  6  87 65 73 74 61 63 61 6f 08          'estacao'
off 15  84 41 33 32 30 05                   'A320'
off 21  82 74 73 03                         'ts'
off 25  90 32 30 32 36 ... 11               '2026-11-12T10:00'
off 43  84 74 65 6d 70 05                   'temp'
off 49  84 32 37 2e 39 05                   '27.9'   <==
off 55  ff                                  terminador
```

A temperatura ocupa **6 bytes**: um byte de codificação `10000100` (string curta de 4 B), os 4 bytes ASCII de `27.9` e um *backlen* que permite percorrer a lista de trás para frente. Campos e valores ficam alternados num único bloco contíguo, sem ponteiros. A codificação é escolhida valor a valor: `temp = 28` vira um inteiro de 7 bits num único byte (`1c`).

As codificações são **adaptativas**. Com 128 campos o hash continua em listpack (1.832 B, 14,3 B/campo). No 129º campo ele vira `hashtable` (7.304 B, 56,6 B/campo), um salto de **3,99x** na memória. O mesmo acontece com um valor de 65 B, já que `hash-max-listpack-value` é 64. A conversão não se desfaz quando os campos são apagados; só um recarregamento (`DEBUG RELOAD`) reavalia o limiar. Entre as strings, `28` é `int` (32 B), `27.9` é `embstr` (40 B, uma única alocação) e um texto de 51 B é `raw` (88 B).

No disco, o mesmo listpack aparece **byte a byte** dentro do `dump.rdb`, no offset 85: `10 18 'inmet:A320:2026-11-12T10' 38 <listpack>`. O script confirma que os bytes são idênticos aos da memória, e o `redis-check-rdb` valida o arquivo ("Checksum OK"). Já o AOF guarda o **comando**, não o objeto: `*8 $4 HSET $24 inmet:A320:2026-11-12T10 ... $4 temp $4 27.9`. Em modo standalone o `CLUSTER KEYSLOT` não está disponível, então calculamos o slot que a chave teria num cluster: `CRC16 mod 16384 = 2643`.

# D2 — Escrita e durabilidade: AOF, kill -9 e recuperação

*Saída: `outputs/d2_durabilidade.txt`. Conceitos: seção 04 (AOF multi-parte, `appendfsync`, RDB).*

Quem protege a escrita é o **AOF multi-parte**: um `base.rdb`, um `incr.aof` e um `manifest` dentro de `appendonlydir/`. Depois de um `BGREWRITEAOF` o `incr` fica vazio. Três lotes de 2.000 `HSET` fazem o arquivo crescer de forma linear (276.023 → 552.023 → 828.024 B), exatamente **138 B por comando**, que é o tamanho do comando em RESP.

**kill -9.** Com 6.501 chaves no servidor (uma rajada de 500 `HSET` e um marcador gravado por último), enviamos `docker kill -s SIGKILL`. O processo morreu com exit 137 (128 + 9), cerca de 0,6 s depois da última resposta, ou seja, dentro da janela de 1 s do fsync. Ao reiniciar, o log mostra a recuperação: `Reading RDB base file on AOF loading... DB loaded from incr file appendonly.aof.3.incr.aof`. O resultado foi **DBSIZE 6.501 → 6.501, zero perdas**, com o marcador presente. A explicação está na ordem das operações. Com `everysec`, o Redis chama `write()` no AOF antes de responder ao cliente, e só o `fsync()` é periódico. O `kill -9` mata o processo, mas os bytes já estão no *page cache* do kernel. A perda de até ~1 s prometida pelo `everysec` só acontece se o **sistema operacional** cair.

**Escrita rasgada.** Com o servidor parado, cortamos 20 B do fim do `incr.aof` para simular um comando gravado pela metade. O `redis-check-aof` acusou `Expected to read 34 bytes, got 14 bytes` e `ok_up_to=853422`. Ao subir, o Redis registrou `!!! Truncating the AOF ... at offset 853422 !!!` e carregou o restante (`aof-load-truncated yes`). Perdeu-se **apenas o último comando** (6.502 → 6.501): o comando é a unidade atômica de recuperação.

**Contraste com RDB.** No servidor sem AOF, gravamos 5.000 leituras, fizemos `SAVE` (a "foto", 460.095 B) e gravamos mais 3.000. Depois do `kill -9` voltaram **5.000 chaves: 3.000 perdidas**. A durabilidade do RDB é a da última foto.

# D3 — Concorrência e versões: o atendente único

*Saída: `outputs/d3_concorrencia.txt`. Conceitos: seções 04 e 6.2 (MULTI/EXEC, WATCH, ausência de MVCC).*

O Redis não tem MVCC. Seguindo o enunciado, a demonstração mostra **a ausência e o que a substitui**. Usamos duas conexões TCP reais (A e B):

- **MULTI/EXEC.** O `HSET temp 28.4` de A responde `QUEUED`. Enquanto isso, B lê `"27.9"`. Depois do `EXEC` de A, B lê `"28.4"`. B nunca tem um *snapshot*: vê o que está no quadro no instante da leitura.
- **WATCH (otimista).** B observa a chave e lê 27.9. A grava 28.4. O `EXEC` de B devolve `(nil)` e o 30.0 de B é descartado.
- **Sem WATCH.** A e B leem 27.9, A grava 28.4 e B grava 30.0. O resultado final é 30.0 e a correção de A some (*lost update*).
- **Corrida real (duas threads × 2.000 incrementos).** Com `HGET` + `HSET` feitos no cliente, o resultado foi **2.311 em vez de 4.000** (1.689 perdidos). Com `HINCRBY` foram **4.000**. Cada comando é atômico, mas uma sequência de comandos não é.
- **O atendente único é literal.** Um `PING` isolado leva 0,5 ms. Durante um script Lua de 1,4 s (`SLOWLOG`), o `PING` de B levou **1.204 ms**. É o custo de não ter locks: um comando lento (como `KEYS *`) trava todos os clientes.

**Onde fica a versão antiga?** Em lugar nenhum. O `DUMP` da chave após a atualização contém `28.4` e não contém `27.9`: o valor foi mutado no próprio listpack. No `incr.aof`, o 27.9 só aparece como o comando que o criou (`HSET ... temp 27.9`, seguido de `HSET ... temp 28.4`), e o `EXEC` abortado de B não foi registrado. Depois do `BGREWRITEAOF`, o novo `base.rdb` contém `28.4` e não contém `27.9`.

# D4 — Limpeza: quem remove o que ficou velho?

*Saída: `outputs/d4_limpeza.txt`. Conceitos: seção 04 (`serverCron`, expiração, eviction LRU/LFU aproximada), seção 2.3 (contraste com VACUUM).*

Não há VACUUM porque não há versões mortas. A limpeza tem quatro mecanismos, cada um com números de antes e depois:

| Mecanismo | Antes | Depois |
|---|---|---|
| Sobrescrita (10.000 `HSET` na mesma chave) | chave = 104 B | chave = 104 B (*in place*, sem lixo) |
| Expiração ativa (8.760 chaves, TTL 3 s, sem acesso) | 8.760 chaves, +1,4 MB | 0 chaves em 3,5 s; `expired_keys` = 8.760 |
| Eviction (`maxmemory` = base + 2 MiB, `allkeys-lru`) | 36.744 chaves inseridas | 17.955 vivas (18.789 despejadas); `used_memory` colado no limite |
| `UNLINK` de um hash com 200 mil campos | `used_memory` 12,8 MB | 1,7 MB em < 0,5 s (thread *lazyfree*) |
| `BGREWRITEAOF` (1 chave, 20.001 comandos no log) | 1.300.338 B | 284 B (**4.579x menor**) |

Na **expiração** há dois caminhos. O ciclo ativo do `serverCron` apagou as 8.760 chaves sem que ninguém as acessasse, gastando 11 ms de CPU. O caminho preguiçoso aparece quando o ciclo ativo é desligado (`DEBUG SET-ACTIVE-EXPIRE 0`): a chave vencida continua contada no keyspace até o primeiro `GET`, que a remove (`expired_keys +1`). Na **eviction**, um mês de leituras foi marcado como "quente" (lido a cada rodada). No fim, **88% das quentes e 48% das frias** sobreviveram, o que mostra o LRU aproximado (amostra de 5 chaves, `maxmemory-samples`) funcionando. Com `noeviction`, a escrita recebe `command not allowed when used memory > 'maxmemory'`, mas as leituras continuam respondendo. No **UNLINK**, a resposta veio em 0,27 ms porque a liberação é assíncrona. O RSS só caiu depois de `MEMORY PURGE` (de 34,3 para 25,1 MB). Enquanto isso, a diferença aparece em `mem_fragmentation_ratio`, que chegou a 20. A **reescrita do AOF** é a "compactação" do Redis: troca o histórico de comandos por uma foto do estado atual.

# D5 — Posição no triângulo RUM

*Saída: `outputs/d5_rum.txt`, figura `outputs/rum_redis.png`. Conceito: seção 1.1 (conjectura RUM).*

| Amplificação | Medida (8.760 leituras, 67 B lógicos cada) | Resultado |
|---|---|---|
| **M** — memória | Δ `used_memory` / bytes lógicos | **2,07x** (138,7 B por leitura) |
| M — disco | AOF / lógico; RDB / lógico | 2,06x; 1,37x |
| **U** — escrita (`everysec`) | bytes no AOF e `write_bytes` (`/proc/1/io`) por update de 4 B | 65 B de log; **66,9 B físicos (17x)**; 7.355 ops/s |
| U — escrita (`always`) | idem | 65 B de log; **4.160 B físicos (1.040x)**; 275 ops/s |
| U — snapshot | `BGSAVE` depois de mudar 1 campo | 806.015 B (o dataset inteiro); CoW de 745 KB |
| **R** — leitura | 5.000 `HGET` aleatórios: `read_bytes` | **0 B de disco**; 1,48 µs no servidor; p50 de 0,086 ms |

As medidas confirmam a posição da aula: **o Redis otimiza R e U e paga em M**.

- **R:** uma leitura é uma busca no dicionário em RAM mais uma varredura de poucos bytes no listpack, sem nenhum byte lido do disco.
- **U:** a escrita custa um *append* sequencial. Com `everysec`, as escritas de ~1 s viram uma única ida ao disco, e o custo físico fica próximo do tamanho do comando em RESP. O `always` mostra o outro extremo: cada update força o fsync de uma página de 4 KiB e a vazão cai 27x.
- **M:** o preço aparece no volume: 2x os bytes lógicos, e **100% do dataset precisa caber na RAM**. O fork do `BGSAVE` ainda copiou 745 KB por copy-on-write.

A conjectura RUM aparece também dentro do Redis. O listpack economiza M (14 B/campo) pagando R e U (varredura linear e realocação), e por isso só vale até 128 campos. O hashtable compra R e U com 4x mais memória (D1).

![Posição do Redis no triângulo RUM (valores medidos; os demais motores seguem a posição qualitativa da aula).](../outputs/rum_redis.png){ width=55% }

# D6 — Extensão: séries temporais

*Saída: `outputs/d6_extensao.txt`. Conceitos: seções 07 e 08 (time series no core do Redis 8, chunks com compressão estilo Gorilla).*

Criamos `ts:A320:temp` (`DUPLICATE_POLICY LAST`, labels `estacao`, `grandeza`, `uf`), uma regra `TS.CREATERULE ... AGGREGATION max 86400000` para a máxima diária e a série de umidade. As 8.760 amostras foram carregadas em 124 ms com `TS.MADD`.

**Onde o índice mora.** Não existe um índice separado do dado: **a série é a própria estrutura de acesso**. É uma lista ordenada de 13 *chunks* de 4 KiB, comprimidos com delta-of-delta nos timestamps e XOR nos valores, guardada **dentro do valor da chave, na RAM** (`TYPE` = `TSDB-TYPE`). Cada chunk guarda ~680 amostras a ~6 B/amostra, contra 16 B sem compressão. A busca por intervalo localiza os chunks pela ordem temporal e os descomprime. As **labels** ficam num índice invertido em memória do módulo (`TS.QUERYINDEX`, `TS.MRANGE FILTER uf=PB GROUPBY grandeza`). No disco a série aparece no `base.rdb` com o byte de tipo 7 (`RDB_TYPE_MODULE_2`) seguido do id do módulo, que serializa os próprios chunks; no AOF, ela aparece como comandos `TS.*`. Temperatura e umidade de um ano ocupam 78 KB em séries, contra 1,2 MB como 8.760 HASHes (**16x menos**).

**É atualizado junto com o dado?** Sim. A conexão A executou `TS.ADD` e a conexão B executou `TS.RANGE` no mesmo timestamp logo em seguida: **1.000 de 1.000** amostras estavam visíveis já na primeira leitura. Uma série nova com labels apareceu no `TS.QUERYINDEX` na consulta seguinte. A exceção é a **regra de agregação**: depois de duas amostras (31.0 e 33.5) num dia novo, `max_diaria` continuava vazia. O máximo (33.5) só apareceu quando chegou a primeira amostra do dia seguinte, que fecha o bucket.

**Versões no mundo das séries.** Gravamos 27.9 e depois 28.4 no mesmo timestamp. A `DUPLICATE_POLICY` decide o resultado sem guardar versões: BLOCK recusa a segunda escrita (fica 27.9), LAST e MAX ficam com 28.4, e MIN e FIRST ficam com 27.9.

**Bônus (seção 09).** Um índice do Query Engine (`FT.CREATE ... ON HASH PREFIX inmet:`) indexou as 8.760 chaves em background em 310 ms. Depois disso, um `HSET` com temp 41.7 apareceu no `FT.SEARCH @temp:[41 +inf]` imediatamente, e sumiu logo após o `HDEL`. Esse índice também mora na RAM e é mantido de forma síncrona a cada escrita.

# Síntese

| Pergunta | Resposta do Redis (com evidência) |
|---|---|
| Onde está a leitura? | Listpack de 56 B dentro de um `robj` no dict global; idêntico byte a byte no RDB; como comando no AOF (D1) |
| Qual log protege? | AOF multi-parte; `kill -9` não perde escritas confirmadas; RDB sozinho perdeu 3.000 (D2) |
| O que B vê? | O valor atual, sem snapshot nem versão antiga; WATCH faz o controle otimista (D3) |
| Quem limpa? | Ninguém precisa limpar versões; TTL, eviction, lazyfree e reescrita do AOF (D4) |
| RUM | R e U baixos, M alto: 0 B de disco por leitura, ~65 B por update, 2,07x em RAM (D5) |
| Extensão | Série temporal = estrutura de acesso na RAM, atualizada de forma síncrona; agregação só no fechamento do bucket (D6) |

O "quadro branco com um atendente" resume bem o Redis. Não há versões, então não há o que limpar nem snapshot para ler. A atomicidade vem do atendente único, que não intercala comandos, e a durabilidade vem de anotar cada pedido num diário. O preço é a memória, e também o fato de que um único pedido lento faz toda a fila esperar.

**Reprodução:** `./run_all.sh` (Linux, macOS ou Git Bash) ou `./run_all.ps1` (PowerShell). Requer apenas Docker. Valores de tempo e as porcentagens da eviction variam entre execuções; os tamanhos em bytes são determinísticos.
